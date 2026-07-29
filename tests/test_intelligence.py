"""
Tests for intelligence layer - memory, knowledge graph, retrieval, self-healing
"""

import pytest
import asyncio
import uuid
from datetime import datetime, timezone, timedelta

from contracts.memory import MemoryTier
from contracts.knowledge_graph import EntityType, RelationType, GraphEntity, GraphRelation
from contracts.core import FailureClass, ExecutionContext
from intelligence.memory import InMemoryMemoryManager
from intelligence.knowledge_graph import InMemoryKnowledgeGraph
from intelligence.retrieval import HybridRetriever, BM25Retriever
from intelligence.self_healing import SelfHealingEngine, InMemorySelfHealingStore


class TestMemoryManager:
    @pytest.mark.asyncio
    async def test_store_and_retrieve(self):
        manager = InMemoryMemoryManager()

        entry_id = await manager.store(MemoryTier.L1_CONVERSATION, "key1", "hello world")
        assert entry_id

        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "key1")
        assert entry is not None
        assert entry.content == "hello world"
        assert entry.access_count == 1  # Retrieved once

        entry2 = await manager.retrieve(MemoryTier.L1_CONVERSATION, "key1")
        assert entry2.access_count == 2

    @pytest.mark.asyncio
    async def test_retrieve_nonexistent(self):
        manager = InMemoryMemoryManager()
        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "nonexistent")
        assert entry is None

    @pytest.mark.asyncio
    async def test_search(self):
        manager = InMemoryMemoryManager()

        await manager.store(MemoryTier.L1_CONVERSATION, "greeting", "hello world")
        await manager.store(MemoryTier.L1_CONVERSATION, "farewell", "goodbye world")
        await manager.store(MemoryTier.L2_WORKING, "question", "how are you?")

        results = await manager.search("hello", [MemoryTier.L1_CONVERSATION, MemoryTier.L2_WORKING])
        assert len(results) >= 1
        # Should find "hello world"
        assert any("hello" in str(r.content).lower() for r in results)

    @pytest.mark.asyncio
    async def test_consolidation(self):
        manager = InMemoryMemoryManager()

        # Store with high access count to meet criteria
        await manager.store(MemoryTier.L1_CONVERSATION, "important", "important data")
        # Manually bump access count
        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "important")
        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "important")
        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "important")
        # Now access_count should be 3

        moved = await manager.consolidate(
            MemoryTier.L1_CONVERSATION, MemoryTier.L2_WORKING, {"min_access_count": 2, "max_entries": 10}
        )
        assert moved == 1

        # Should be in L2 now
        l1_entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "important")
        assert l1_entry is None

        l2_entry = await manager.retrieve(MemoryTier.L2_WORKING, "important")
        assert l2_entry is not None
        assert l2_entry.content == "important data"

    @pytest.mark.asyncio
    async def test_decay(self):
        manager = InMemoryMemoryManager()
        await manager.store(MemoryTier.L1_CONVERSATION, "key1", "data")
        entry = await manager.retrieve(MemoryTier.L1_CONVERSATION, "key1")
        initial_confidence = entry.confidence

        await manager.decay(MemoryTier.L1_CONVERSATION, decay_factor=0.5)

        entry_after = await manager.retrieve(MemoryTier.L1_CONVERSATION, "key1")
        assert entry_after.confidence == initial_confidence * 0.5

    @pytest.mark.asyncio
    async def test_context_window(self):
        manager = InMemoryMemoryManager()
        await manager.store(MemoryTier.L1_CONVERSATION, "k1", "a" * 100)
        await manager.store(MemoryTier.L2_WORKING, "k2", "b" * 100)

        ctx = await manager.get_context_window("task-123", max_tokens=100)  # 400 chars
        assert ctx["task_id"] == "task-123"
        assert len(ctx["memories"]) >= 1
        assert ctx["total_chars"] <= 400

    @pytest.mark.asyncio
    async def test_count(self):
        manager = InMemoryMemoryManager()
        await manager.store(MemoryTier.L1_CONVERSATION, "k1", "v1")
        await manager.store(MemoryTier.L1_CONVERSATION, "k2", "v2")
        await manager.store(MemoryTier.L2_WORKING, "k3", "v3")

        counts = await manager.count()
        assert counts[MemoryTier.L1_CONVERSATION.value] == 2
        assert counts[MemoryTier.L2_WORKING.value] == 1

        l1_count = await manager.count(MemoryTier.L1_CONVERSATION)
        assert l1_count[MemoryTier.L1_CONVERSATION.value] == 2


class TestKnowledgeGraph:
    @pytest.mark.asyncio
    async def test_add_and_query_entity(self):
        kg = InMemoryKnowledgeGraph()
        entity = GraphEntity(
            entity_id="func-1",
            entity_type=EntityType.FUNCTION,
            name="my_func",
            qualified_name="module.my_func",
            file_path="src/module.py",
            line_start=10,
            line_end=20,
            properties={},
            source_hash="hash-123",
        )
        await kg.add_entity(entity)

        results = await kg.query_entities(EntityType.FUNCTION, {"name": "my_func"})
        assert len(results) == 1
        assert results[0].entity_id == "func-1"

    @pytest.mark.asyncio
    async def test_add_relation_and_traverse(self):
        kg = InMemoryKnowledgeGraph()

        # Create entities
        for eid, name in [("file-1", "main.py"), ("func-1", "main"), ("func-2", "helper")]:
            await kg.add_entity(
                GraphEntity(
                    entity_id=eid,
                    entity_type=EntityType.FUNCTION if "func" in eid else EntityType.FILE,
                    name=name,
                    qualified_name=name,
                    file_path="src/main.py",
                    line_start=1,
                    line_end=10,
                    properties={},
                    source_hash="",
                )
            )

        # Add relations: func-1 CALLS func-2
        rel = GraphRelation(
            relation_id="rel-1",
            source_id="func-1",
            target_id="func-2",
            relation_type=RelationType.CALLS,
        )
        await kg.add_relation(rel)

        # Traverse from func-1 following CALLS
        result = await kg.traverse("func-1", [RelationType.CALLS], max_depth=2)
        assert len(result["entities"]) == 2  # func-1 and func-2
        assert len(result["relations"]) == 1

    @pytest.mark.asyncio
    async def test_impact_analysis(self):
        kg = InMemoryKnowledgeGraph()

        # Create: lib.py defines func_lib, main.py calls it
        await kg.add_entity(
            GraphEntity("file-lib", EntityType.FILE, "lib.py", "lib", "lib.py", 1, 100, {}, "")
        )
        await kg.add_entity(
            GraphEntity("func-lib", EntityType.FUNCTION, "func_lib", "lib.func_lib", "lib.py", 1, 10, {}, "")
        )
        await kg.add_entity(
            GraphEntity("func-main", EntityType.FUNCTION, "main", "main.main", "main.py", 1, 10, {}, "")
        )

        # main CALLS func_lib
        await kg.add_relation(
            GraphRelation("rel-1", "func-main", "func-lib", RelationType.CALLS)
        )

        impact = await kg.impact_analysis("func-lib", "breaking")
        assert impact["entity_id"] == "func-lib"
        assert impact["impacted_count"] >= 1
        assert any(e["entity_id"] == "func-main" for e in impact["impacted"])
        assert impact["risk"] in ["medium", "high"]

    @pytest.mark.asyncio
    async def test_find_cycles(self):
        kg = InMemoryKnowledgeGraph()

        # Create cycle: a -> b -> c -> a
        for eid in ["a", "b", "c"]:
            await kg.add_entity(
                GraphEntity(eid, EntityType.FUNCTION, eid, eid, "file.py", 1, 10, {}, "")
            )

        await kg.add_relation(GraphRelation("r1", "a", "b", RelationType.CALLS))
        await kg.add_relation(GraphRelation("r2", "b", "c", RelationType.CALLS))
        await kg.add_relation(GraphRelation("r3", "c", "a", RelationType.CALLS))

        cycles = await kg.find_cycles(EntityType.FUNCTION)
        assert len(cycles) >= 1
        # Cycle should contain a, b, c
        assert any("a" in cycle and "b" in cycle and "c" in cycle for cycle in cycles)

    @pytest.mark.asyncio
    async def test_no_cycle(self):
        kg = InMemoryKnowledgeGraph()
        for eid in ["a", "b", "c"]:
            await kg.add_entity(
                GraphEntity(eid, EntityType.FUNCTION, eid, eid, "file.py", 1, 10, {}, "")
            )
        await kg.add_relation(GraphRelation("r1", "a", "b", RelationType.CALLS))
        await kg.add_relation(GraphRelation("r2", "b", "c", RelationType.CALLS))

        cycles = await kg.find_cycles(EntityType.FUNCTION)
        assert len(cycles) == 0

    @pytest.mark.asyncio
    async def test_call_graph(self):
        kg = InMemoryKnowledgeGraph()
        await kg.add_entity(GraphEntity("f1", EntityType.FUNCTION, "f1", "f1", "f.py", 1, 10, {}, ""))
        await kg.add_entity(GraphEntity("f2", EntityType.FUNCTION, "f2", "f2", "f.py", 11, 20, {}, ""))
        await kg.add_entity(GraphEntity("f3", EntityType.FUNCTION, "f3", "f3", "f.py", 21, 30, {}, ""))

        await kg.add_relation(GraphRelation("r1", "f1", "f2", RelationType.CALLS))
        await kg.add_relation(GraphRelation("r2", "f2", "f3", RelationType.CALLS))
        await kg.add_relation(GraphRelation("r3", "f3", "f1", RelationType.CALLS))  # Cycle

        # Outgoing from f1 should give f2
        out_graph = await kg.get_call_graph("f1", direction="outgoing")
        assert len(out_graph["edges"]) == 1
        assert any(e["target_id"] == "f2" for e in out_graph["edges"])

        # Incoming to f1 should give f3
        in_graph = await kg.get_call_graph("f1", direction="incoming")
        assert any(e["source_id"] == "f3" for e in in_graph["edges"])

        # Both should give 2 edges
        both_graph = await kg.get_call_graph("f1", direction="both")
        assert len(both_graph["edges"]) == 2


class TestRetrieval:
    def test_bm25_basic(self):
        retriever = BM25Retriever()
        docs = [
            {"content": "Python is great for AI", "id": "1"},
            {"content": "Java is good for enterprise", "id": "2"},
            {"content": "Python and Java are programming languages", "id": "3"},
        ]
        retriever.add_documents(docs, text_field="content")

        results = retriever.search("Python AI", top_k=2)
        # First doc should rank highest for "Python AI"
        assert len(results) == 2
        # Doc 0 has Python and AI
        top_idx, top_score = results[0]
        assert top_idx == 0 or docs[top_idx]["id"] == "1"

    @pytest.mark.asyncio
    async def test_hybrid_retriever(self):
        retriever = HybridRetriever()
        memories = [
            {"content": "The user likes Python programming", "id": "1", "tier": "L1"},
            {"content": "Project uses FastAPI for backend", "id": "2", "tier": "L2"},
            {"content": "Deployment on Kubernetes", "id": "3", "tier": "L3"},
        ]
        retriever.index_memories(memories)

        results = await retriever.search("Python backend", limit=2)
        assert len(results) == 2
        # Results should be scored
        assert all("score" in r for r in results)

    @pytest.mark.asyncio
    async def test_hybrid_empty(self):
        retriever = HybridRetriever()
        results = await retriever.search("anything")
        assert results == []


class TestSelfHealing:
    @pytest.mark.asyncio
    async def test_classify_failures(self):
        engine = SelfHealingEngine(store=InMemorySelfHealingStore())

        assert engine.classify_failure(ConnectionError("Connection failed")) == FailureClass.NETWORK
        assert engine.classify_failure(TimeoutError("Timeout")) == FailureClass.NETWORK
        assert engine.classify_failure(RuntimeError("database connection failed")) == FailureClass.INFRASTRUCTURE
        assert engine.classify_failure(RuntimeError("LLM token limit exceeded")) == FailureClass.MODEL
        assert engine.classify_failure(PermissionError("Unauthorized")) == FailureClass.POLICY
        assert engine.classify_failure(RuntimeError("Out of memory")) == FailureClass.RESOURCE

    @pytest.mark.asyncio
    async def test_analyze_failure(self, execution_context):
        store = InMemorySelfHealingStore()
        engine = SelfHealingEngine(store=store)

        # "Connection timeout to database" contains both connection/timeout and database
        # After fixing classification priority (infra before network), this is INFRA
        error = RuntimeError("Connection timeout to database")
        signature = await engine.analyze_failure(error, execution_context)

        assert signature.error_type == "RuntimeError"
        assert signature.failure_class == FailureClass.INFRASTRUCTURE
        assert signature.signature_id
        assert signature.occurrences == 1

        # Pure network error should still be NETWORK
        error2 = RuntimeError("Connection timeout")
        sig2 = await engine.analyze_failure(error2, execution_context)
        assert sig2.failure_class == FailureClass.NETWORK

    @pytest.mark.asyncio
    async def test_generate_remediation_heuristic(self, execution_context):
        store = InMemorySelfHealingStore()
        engine = SelfHealingEngine(store=store)

        error = ConnectionError("Network timeout")
        signature = await engine.analyze_failure(error, execution_context)

        plan = await engine.generate_remediation(signature)
        assert plan is not None
        assert plan.signature_id == signature.signature_id
        assert plan.plan_id
        assert len(plan.remediation_steps) > 0
        assert plan.confidence > 0

    @pytest.mark.asyncio
    async def test_record_outcome(self, execution_context):
        store = InMemorySelfHealingStore()
        engine = SelfHealingEngine(store=store)

        error = RuntimeError("Test error")
        sig = await engine.analyze_failure(error, execution_context)
        plan = await engine.generate_remediation(sig)

        initial_rate = plan.success_rate
        await engine.record_outcome(plan.plan_id, True)

        # Should have increased
        plan_data = await store.get_remediation_plan(plan.plan_id)
        import json

        plan_dict = json.loads(plan_data)
        assert plan_dict["success_rate"] > initial_rate
        assert plan_dict["attempts"] == 1

        # Record failure
        await engine.record_outcome(plan.plan_id, False)
        plan_data2 = await store.get_remediation_plan(plan.plan_id)
        plan_dict2 = json.loads(plan_data2)
        assert plan_dict2["attempts"] == 2

    @pytest.mark.asyncio
    async def test_existing_plan_reuse(self, execution_context):
        """If plan with high success rate exists, it should be reused."""
        store = InMemorySelfHealingStore()
        engine = SelfHealingEngine(store=store)

        error = RuntimeError("Same error for reuse test")
        sig1 = await engine.analyze_failure(error, execution_context)
        plan1 = await engine.generate_remediation(sig1)

        # Make it high success - need 12+ successes to exceed 0.7 threshold from 0 start
        # EMA: 1 - 0.9^n > 0.7 => n >= 12
        for _ in range(15):
            await engine.record_outcome(plan1.plan_id, True)

        # Analyze same error again - should get same signature and reuse plan
        sig2 = await engine.analyze_failure(error, execution_context)
        # Signature might differ due to context hash if context same? Let's check
        # For reuse test, we need same error message and same context
        # The signature_id is based on error_type, message, context_hash, class
        # So same error + same context => same signature
        assert sig1.signature_id == sig2.signature_id

        plan2 = await engine.generate_remediation(sig2)
        assert plan2.plan_id == plan1.plan_id  # Reused

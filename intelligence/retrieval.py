"""
intelligence/retrieval.py - Hybrid retriever (BM25 + Vector + Graph + Reranker)
Simplified implementation for local testing, structure for production.
"""

from __future__ import annotations

from typing import List, Dict, Any, Optional
import logging
import math
from collections import Counter
import re

logger = logging.getLogger(__name__)


class BM25Retriever:
    """Simple BM25 implementation for text retrieval."""

    def __init__(self, k1: float = 1.5, b: float = 0.75):
        self.k1 = k1
        self.b = b
        self.documents: List[Dict[str, Any]] = []
        self.doc_lengths: List[int] = []
        self.avgdl: float = 0
        self.doc_freqs: List[Dict[str, int]] = []
        self.idf: Dict[str, float] = {}
        self.N = 0

    def _tokenize(self, text: str) -> List[str]:
        return re.findall(r"\w+", text.lower())

    def add_documents(self, docs: List[Dict[str, Any]], text_field: str = "content"):
        self.documents = docs
        self.N = len(docs)
        self.doc_lengths = []
        self.doc_freqs = []
        df = Counter()

        for doc in docs:
            text = doc.get(text_field, "")
            if isinstance(text, dict):
                import json

                text = json.dumps(text)
            tokens = self._tokenize(str(text))
            self.doc_lengths.append(len(tokens))
            freq = Counter(tokens)
            self.doc_freqs.append(freq)
            for term in freq:
                df[term] += 1

        self.avgdl = sum(self.doc_lengths) / self.N if self.N > 0 else 0

        # Compute IDF
        self.idf = {}
        for term, freq in df.items():
            # BM25 IDF
            self.idf[term] = math.log((self.N - freq + 0.5) / (freq + 0.5) + 1)

    def search(self, query: str, top_k: int = 10) -> List[tuple[int, float]]:
        query_tokens = self._tokenize(query)
        scores = []

        for idx, doc_freq in enumerate(self.doc_freqs):
            score = 0.0
            doc_len = self.doc_lengths[idx]
            for term in query_tokens:
                if term not in doc_freq:
                    continue
                tf = doc_freq[term]
                idf = self.idf.get(term, 0)
                # BM25 term score
                numerator = tf * (self.k1 + 1)
                denominator = tf + self.k1 * (1 - self.b + self.b * doc_len / self.avgdl) if self.avgdl > 0 else 1
                score += idf * numerator / denominator
            scores.append((idx, score))

        scores.sort(key=lambda x: x[1], reverse=True)
        return scores[:top_k]


class HybridRetriever:
    """
    Hybrid retrieval combining:
    - BM25 (keyword)
    - Vector similarity (placeholder for Qdrant)
    - Graph traversal (knowledge graph)
    - Cross-encoder reranking (placeholder)
    """

    def __init__(self, knowledge_graph=None, vector_store=None):
        self.kg = knowledge_graph
        self.vector_store = vector_store
        self.bm25 = BM25Retriever()
        self._memory_docs: List[Dict[str, Any]] = []

    def index_memories(self, memories: List[Dict[str, Any]]):
        """Index memories for BM25 search."""
        self._memory_docs = memories
        self.bm25.add_documents(memories, text_field="content")

    async def search(
        self, query: str, tiers: Optional[List[str]] = None, limit: int = 10, alpha: float = 0.5
    ) -> List[Dict[str, Any]]:
        """
        Hybrid search:
        - alpha=0 => pure BM25, alpha=1 => pure vector, 0.5 => hybrid
        - Then rerank with graph context if available
        """
        if not self._memory_docs:
            return []

        # BM25 scores
        bm25_results = self.bm25.search(query, top_k=limit * 2)
        bm25_scores = {idx: score for idx, score in bm25_results}

        # Normalize BM25 scores
        max_bm25 = max(bm25_scores.values()) if bm25_scores else 1.0
        normalized_bm25 = {k: v / max_bm25 if max_bm25 > 0 else 0 for k, v in bm25_scores.items()}

        # Vector scores (placeholder - would use Qdrant)
        vector_scores = {}
        if self.vector_store:
            try:
                # Placeholder for vector search
                # vector_results = await self.vector_store.search(query, limit*2)
                # For now, mock with BM25 scores degraded
                vector_scores = {k: v * 0.8 for k, v in normalized_bm25.items()}
            except Exception as e:
                logger.warning(f"Vector search failed: {e}")
        else:
            # Without vector store, use BM25 as proxy
            vector_scores = normalized_bm25

        # Combine
        combined: Dict[int, float] = {}
        all_indices = set(normalized_bm25.keys()) | set(vector_scores.keys())
        for idx in all_indices:
            bm25_s = normalized_bm25.get(idx, 0)
            vec_s = vector_scores.get(idx, 0)
            combined[idx] = (1 - alpha) * bm25_s + alpha * vec_s

        # Sort by combined score
        sorted_indices = sorted(combined.items(), key=lambda x: x[1], reverse=True)[:limit]

        results = []
        for idx, score in sorted_indices:
            doc = self._memory_docs[idx]
            result = {
                **doc,
                "score": score,
                "bm25_score": normalized_bm25.get(idx, 0),
                "vector_score": vector_scores.get(idx, 0),
            }
            # Enrich with graph context if available
            if self.kg and "entity_id" in doc:
                try:
                    graph_ctx = await self.kg.traverse(doc["entity_id"], [], max_depth=1)
                    result["graph_context"] = graph_ctx
                except Exception:
                    pass
            results.append(result)

        # Reranking (placeholder - would use cross-encoder)
        # For now, just return sorted by combined score
        return results

    async def search_with_graph(self, query: str, start_entity_id: str, limit: int = 10) -> List[Dict[str, Any]]:
        """Search with graph expansion from start entity."""
        if not self.kg:
            return await self.search(query, limit=limit)

        # Traverse graph from start entity
        traversal = await self.kg.traverse(start_entity_id, [], max_depth=2)
        # Filter docs that are in traversal
        traversal_entity_ids = set()
        for ent in traversal.get("entities", []):
            if isinstance(ent, dict):
                traversal_entity_ids.add(ent.get("entity_id"))
            elif hasattr(ent, "entity_id"):
                traversal_entity_ids.add(ent.entity_id)

        # Score docs higher if they're in graph traversal
        all_results = await self.search(query, limit=limit * 2)
        for result in all_results:
            if result.get("entity_id") in traversal_entity_ids:
                result["score"] *= 1.5
                result["graph_boost"] = True

        all_results.sort(key=lambda x: x["score"], reverse=True)
        return all_results[:limit]

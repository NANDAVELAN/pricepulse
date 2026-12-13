import React, { useEffect, useRef, useState } from "react";
import { api } from "../api/client";

const SUGGESTIONS = [
  "Why are sales up today?",
  "What should I reorder?",
  "Top sellers today",
  "Which category leads?",
  "Are we priced above competitors?",
];

export default function ChatCard({ storeId, sourceMeta, overviewVersion }) {
  const [messages, setMessages] = useState([]);
  const [input, setInput] = useState("");
  const [loading, setLoading] = useState(false);
  const listRef = useRef(null);

  useEffect(() => {
    let cancelled = false;
    async function seedInitial() {
      try {
        const res = await api.sendChat({
          store_id: storeId,
          question: "Why are sales up today?",
          history: [],
        });
        if (!cancelled) {
          setMessages([
            { role: "user", content: "Why are sales up today?" },
            { role: "assistant", content: res.answer, sources: res.context_sources },
          ]);
        }
      } catch {
        if (!cancelled) setMessages([]);
      }
    }
    seedInitial();
    return () => {
      cancelled = true;
    };
  }, [storeId, overviewVersion]);

  useEffect(() => {
    if (listRef.current) {
      listRef.current.scrollTop = listRef.current.scrollHeight;
    }
  }, [messages, loading]);

  async function handleAsk(questionText) {
    const q = questionText.trim();
    if (!q || loading) return;
    const history = messages.map((m) => ({ role: m.role, content: m.content }));
    setMessages((prev) => [...prev, { role: "user", content: q }]);
    setInput("");
    setLoading(true);
    try {
      const res = await api.sendChat({
        store_id: storeId,
        question: q,
        history,
      });
      setMessages((prev) => [
        ...prev,
        { role: "assistant", content: res.answer, sources: res.context_sources },
      ]);
    } catch (err) {
      setMessages((prev) => [
        ...prev,
        {
          role: "assistant",
          content: err.message || "Failed to reach PricePulse assistant.",
          sources: "error",
        },
      ]);
    } finally {
      setLoading(false);
    }
  }

  return (
    <div className="card chat">
      <div className="chead">
        <div>
          <h2>Ask PricePulse</h2>
          <span>
            Ask about your store in plain English. Powered by Hugging Face (OpenRouter fallback) querying live Redshift Gold tables.
          </span>
        </div>
        <div className="ctx">
          <span>Store {storeId}</span>
          <span>{sourceMeta?.warehouse || "pricepulse_gold"}</span>
          <span>
            {sourceMeta?.mode === "aws"
              ? sourceMeta?.llm_connected
                ? `${sourceMeta?.llm_provider || "HuggingFace"}: connected`
                : `${sourceMeta?.llm_provider || "HuggingFace / OpenRouter"}: key needed`
              : "Mock assistant"}
          </span>
        </div>
      </div>

      <div className="msgs" ref={listRef} aria-live="polite">
        {messages.map((m, idx) =>
          m.role === "user" ? (
            <div key={idx} className="m u">
              {m.content}
            </div>
          ) : (
            <div key={idx} className="m a">
              {m.content}
              {m.sources && <small>Context: {m.sources}</small>}
            </div>
          )
        )}
        {loading && <div className="m a typing">Thinking…</div>}
      </div>

      <div className="cin">
        <div className="sugg">
          {SUGGESTIONS.map((q) => (
            <button key={q} type="button" onClick={() => handleAsk(q)}>
              {q}
            </button>
          ))}
        </div>
        <form
          className="cform"
          onSubmit={(e) => {
            e.preventDefault();
            handleAsk(input);
          }}
        >
          <input
            type="text"
            value={input}
            onChange={(e) => setInput(e.target.value)}
            placeholder="e.g. Which products should I reorder this week?"
            aria-label="Ask a question"
            autoComplete="off"
          />
          <button className="btn pri" type="submit" disabled={loading}>
            Ask
          </button>
        </form>
      </div>
    </div>
  );
}

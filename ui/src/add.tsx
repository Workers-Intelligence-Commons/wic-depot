import { useState } from "react";
import { apiPost } from "./api";

export function AddTextView({ authenticated }: { authenticated: boolean }) {
  const [title, setTitle] = useState("");
  const [text, setText] = useState("");
  const [licenses, setLicenses] = useState("CC0-1.0");
  const [tags, setTags] = useState("");
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function submit() {
    setError(null);
    setMessage(null);
    const res = await apiPost<{ id: string }>("/api/texts", {
      title: title.trim() || null,
      text,
      licenses: licenses.split(",").map((s) => s.trim()).filter(Boolean),
      tags: tags.split(",").map((s) => s.trim()).filter(Boolean),
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setMessage(`Added ${res.data.id} under review.`);
    setTitle("");
    setText("");
  }

  if (!authenticated) {
    return (
      <section className="v2-card">
        <h2>Add a text</h2>
        <p className="v2-muted">Sign in first to add texts. Your public record carries only your opaque account ID.</p>
      </section>
    );
  }

  return (
    <section className="v2-card v2-stack">
      <h2>Add a text</h2>
      <label className="v2-field">
        <span>Title</span>
        <input value={title} onChange={(e) => setTitle(e.target.value)} />
      </label>
      <label className="v2-field">
        <span>Licenses (comma-separated)</span>
        <input value={licenses} onChange={(e) => setLicenses(e.target.value)} />
      </label>
      <label className="v2-field">
        <span>Tags (comma-separated)</span>
        <input value={tags} onChange={(e) => setTags(e.target.value)} />
      </label>
      <label className="v2-field">
        <span>Text</span>
        <textarea rows={8} value={text} onChange={(e) => setText(e.target.value)} />
      </label>
      <button type="button" className="v2-btn v2-btn-primary" onClick={() => void submit()}>
        Add text
      </button>
      {message && <p className="v2-ok">{message}</p>}
      {error && <p className="v2-err">{error}</p>}
    </section>
  );
}

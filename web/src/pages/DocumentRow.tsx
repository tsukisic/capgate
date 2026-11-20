import { useEffect, useState, type FormEvent } from "react";
import { kb, Unauthorized, type KBDocument, type KBPreview } from "../api";

type RowProps = {
  document: KBDocument;
  prefix: string;
  refresh: () => void;
  onUnauthorized: () => void;
};

export function DocumentRow({ document: doc, prefix, refresh, onUnauthorized }: RowProps) {
  const [editor, setEditor] = useState(false);
  const [preview, setPreview] = useState(false);
  const [operation, setOperation] = useState<AbortController | null>(null);
  const [error, setError] = useState("");
  useEffect(() => () => operation?.abort(), [operation]);

  async function mutate(run: (signal: AbortSignal) => Promise<void>) {
    if (operation) return;
    const controller = new AbortController();
    setOperation(controller);
    setError("");
    try {
      await run(controller.signal);
      if (controller.signal.aborted) return;
      setEditor(false);
      refresh();
    } catch (error) {
      if (controller.signal.aborted) return;
      if (error instanceof Unauthorized) onUnauthorized();
      else setError((error as Error).message);
    } finally {
      if (!controller.signal.aborted) setOperation(null);
    }
  }

  return (
    <>
      <tr>
        <td className="kb-path">
          {doc.path.slice(prefix.length)}
          {doc.active_version_seq !== null && <small>{doc.chunk_count} 块</small>}
        </td>
        <td className="kb-tags">
          {doc.tags.length > 0 ? doc.tags.join("、") : "—"}
        </td>
        <td>{doc.active_version_seq === null ? "—" : "v" + doc.active_version_seq + " " + doc.active_version_status}</td>
        <td>{doc.latest_version_seq === null ? "—" : "v" + doc.latest_version_seq + " " + doc.latest_job_state}</td>
        <td>
          <div className="kb-actions">
            <button
              type="button"
              disabled={doc.active_version_seq === null}
              aria-expanded={preview}
              onClick={() => setPreview((open) => !open)}
            >{preview ? "收起预览" : "预览切块"}</button>
            <button type="button" disabled={!!operation} aria-expanded={editor} onClick={() => setEditor((open) => !open)}>编辑标签</button>
            <button type="button" disabled={!!operation} onClick={() => {
              if (window.confirm("删除文档「" + doc.path + "」？")) {
                void mutate((signal) => kb.delete(doc.path, signal));
              }
            }}>删除</button>
          </div>
          {error && <p role="alert">{error}</p>}
        </td>
      </tr>
      {editor && (
        <tr><td colSpan={5}>
          <TagEditor initialTags={doc.tags} busy={!!operation} save={(tags) => {
            void mutate((signal) => kb.updateTags(doc.path, tags, signal));
          }} />
        </td></tr>
      )}
      {preview && doc.active_version_seq !== null && (
        <tr><td colSpan={5} className="kb-preview">
          <ChunkPreview key={doc.active_version_seq} path={doc.path} onUnauthorized={onUnauthorized} />
        </td></tr>
      )}
    </>
  );
}

function TagEditor({ initialTags, busy, save }: {
  initialTags: string[];
  busy: boolean;
  save: (tags: string[]) => void;
}) {
  const [tags, setTags] = useState(initialTags);
  const [input, setInput] = useState("");
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const tag = input.trim();
    save(tag ? [...tags, tag] : tags);
  }
  return (
    <form onSubmit={submit} className="kb-tag-editor">
      <fieldset disabled={busy} className="kb-fields">
        <legend>编辑标签</legend>
        <div className="kb-actions">
          {tags.map((tag, index) => (
            <button key={index} type="button" aria-label={"移除标签 " + tag} onClick={() => {
              setTags((previous) => previous.filter((_, position) => position !== index));
            }}>{tag} ×</button>
          ))}
        </div>
        <div className="kb-controls">
          <label>新标签<input value={input} onChange={(event) => setInput(event.currentTarget.value)} /></label>
          <button type="button" disabled={!input.trim()} onClick={() => {
            setTags((previous) => [...previous, input.trim()]);
            setInput("");
          }}>添加标签</button>
          <button>保存</button>
        </div>
      </fieldset>
    </form>
  );
}

function ChunkPreview({ path, onUnauthorized }: { path: string; onUnauthorized: () => void }) {
  const [offset, setOffset] = useState(0);
  const [result, setResult] = useState<KBPreview | null>(null);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    kb.preview(path, offset, controller.signal).then((result) => {
      if (!controller.signal.aborted) setResult(result);
    }).catch((error) => {
      if (controller.signal.aborted) return;
      if (error instanceof Unauthorized) onUnauthorized();
      else setError((error as Error).message);
    });
    return () => controller.abort();
  }, [path, offset, retry, onUnauthorized]);

  function show(index: number) {
    setResult(null);
    setError("");
    setOffset(index);
  }

  if (error) {
    return <p role="alert">{error} <button onClick={() => {
      setError("");
      setRetry((value) => value + 1);
    }}>重试</button>{offset > 0 && <button onClick={() => show(0)}>回到开头</button>}</p>;
  }
  if (!result) return <p role="status">加载切块…</p>;
  const next = result.next_chunk;
  return (
    <>
      {result.chunks.length === 0 && <p>暂无切块</p>}
      {result.chunks.map((chunk, index) => (
        <section className="kb-chunk" key={offset + index}>
          <h3>{chunk.heading_path || "切块 " + (offset + index + 1)}</h3>
          {chunk.page_start !== null && (
            <small>
              第 {chunk.page_start}
              {chunk.page_end !== null && chunk.page_end !== chunk.page_start ? "–" + chunk.page_end : ""} 页
            </small>
          )}
          <pre>{chunk.text}</pre>
        </section>
      ))}
      <div className="kb-actions">
        {offset > 0 && <button onClick={() => show(0)}>回到开头</button>}
        {next !== null && (
          <button onClick={() => show(next)}>下一页切块</button>
        )}
      </div>
    </>
  );
}

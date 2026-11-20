import { useCallback, useEffect, useState, type FormEvent } from "react";
import { kb, Unauthorized, type KBJob, type JobState, type KBDirectory } from "../api";
import { DocumentRow } from "./DocumentRow";
import { Table } from "./shared";

const pollInterval = 2000;
const inProgress = (state: JobState) => state === "pending" || state === "running";

type UploadJob = { path: string; id: string };

export default function Documents({ onUnauthorized }: { onUnauthorized: () => void }) {
  const [batch, setBatch] = useState<AbortController | null>(null);
  const [files, setFiles] = useState<File[]>([]);
  const [jobs, setJobs] = useState<UploadJob[]>([]);
  const [errors, setErrors] = useState<string[]>([]);
  const [revision, setRevision] = useState(0);
  const refresh = useCallback(() => setRevision((value) => value + 1), []);
  useEffect(() => () => batch?.abort(), [batch]);

  async function upload(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (batch || files.length === 0) return;
    const form = new FormData(event.currentTarget);
    const target = String(form.get("path")).trim();
    const prefix = String(form.get("prefix")).trim().replace(/\/$/, "");
    const tags = String(form.get("tags")).split(",").map((tag) => tag.trim()).filter(Boolean);
    const controller = new AbortController();
    setBatch(controller);
    setErrors([]);
    const failed: File[] = [];
    for (const file of files) {
      if (controller.signal.aborted) return;
      const path = files.length === 1 && target ? target : [prefix, file.name].filter(Boolean).join("/");
      try {
        const accepted = await kb.upload(path, file, tags, controller.signal);
        if (controller.signal.aborted) return;
        setJobs((previous) => [...previous, { path, id: accepted.job_id }]);
        refresh();
      } catch (error) {
        if (controller.signal.aborted) return;
        if (error instanceof Unauthorized) {
          onUnauthorized();
          return;
        }
        failed.push(file);
        setErrors((previous) => [...previous, path + "：" + (error as Error).message]);
      }
    }
    setFiles(failed);
    setBatch(null);
  }

  return (
    <>
      <form className="kb-upload" onSubmit={upload}>
        <fieldset disabled={!!batch} className="kb-fields">
          <legend>上传文档</legend>
          <label
            className="kb-drop"
            onDragOver={(event) => event.preventDefault()}
            onDrop={(event) => {
              event.preventDefault();
              if (!batch) setFiles(Array.from(event.dataTransfer.files));
            }}
          >
            选择文件或拖放到这里
            <input type="file" multiple onChange={(event) => {
              setFiles(Array.from(event.currentTarget.files ?? []));
              event.currentTarget.value = "";
            }} />
          </label>
          {files.length > 0 && <p className="kb-filenames">{files.map((file) => file.name).join("、")}</p>}
          <div className="kb-controls">
            <label>目标目录<input name="prefix" placeholder="根目录" /></label>
            {files.length === 1 && (
              <label>完整路径<input name="path" placeholder="默认使用目录和文件名" /></label>
            )}
            <label>标签<input name="tags" placeholder="多个标签以逗号分隔" /></label>
            <button disabled={files.length === 0}>{batch ? "上传中…" : "上传"}</button>
          </div>
        </fieldset>
      </form>
      {errors.length > 0 && (
        <ul role="alert">{errors.map((error, index) => <li key={index}>{error}</li>)}</ul>
      )}
      {jobs.length > 0 && (
        <>
          <h2>本次上传</h2>
          <Table headings={["路径", "任务状态"]}>
            {jobs.map((job) => (
              <tr key={job.id}>
                <td>{job.path}</td>
                <td><JobStatus id={job.id} refresh={refresh} onUnauthorized={onUnauthorized} /></td>
              </tr>
            ))}
          </Table>
        </>
      )}
      <h2>文档目录</h2>
      <Directory prefix="" revision={revision} refresh={refresh} onUnauthorized={onUnauthorized} />
    </>
  );
}

function JobStatus({ id, refresh, onUnauthorized }: {
  id: string;
  refresh: () => void;
  onUnauthorized: () => void;
}) {
  const [job, setJob] = useState<KBJob | null>(null);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    async function poll() {
      try {
        const job = await kb.job(id, controller.signal);
        if (controller.signal.aborted) return;
        setJob(job);
        if (inProgress(job.state)) timer = window.setTimeout(poll, pollInterval);
        else refresh();
      } catch (error) {
        if (controller.signal.aborted) return;
        if (error instanceof Unauthorized) onUnauthorized();
        else setError((error as Error).message);
      }
    }
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [id, retry, refresh, onUnauthorized]);
  return (
    <div aria-live="polite">
      {job ? "v" + job.version_seq + " " + job.state : "pending"}
      {job?.error && <small>{job.error}</small>}
      {error && <small>{error}</small>}
      {error && (
        <button type="button" onClick={() => { setError(""); setRetry((value) => value + 1); }}>重试</button>
      )}
    </div>
  );
}

type DirectoryProps = {
  prefix: string;
  revision: number;
  refresh: () => void;
  onUnauthorized: () => void;
};

function Directory({ prefix, revision, refresh, onUnauthorized }: DirectoryProps) {
  const [data, setData] = useState<KBDirectory | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    async function load() {
      try {
        const next = await kb.list(prefix, controller.signal);
        if (controller.signal.aborted) return;
        setData(next);
        setError("");
        if (next.documents.some((doc) => inProgress(doc.latest_job_state))) {
          timer = window.setTimeout(load, pollInterval);
        }
      } catch (error) {
        if (controller.signal.aborted) return;
        if (error instanceof Unauthorized) onUnauthorized();
        else setError((error as Error).message);
      }
    }
    void load();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [prefix, revision, onUnauthorized]);

  return (
    <div className="kb-directory">
      {error && <p role="alert">{error} <button onClick={refresh}>重试</button></p>}
      {!data && !error && <p role="status">加载中…</p>}
      {data?.directories.map((path) => (
        <DirectoryBranch key={path} prefix={path} name={path.slice(prefix.length)} revision={revision} refresh={refresh} onUnauthorized={onUnauthorized} />
      ))}
      {data?.documents.length ? (
        <Table headings={["文档", "标签", "生效版本", "最新任务", "操作"]}>
          {data.documents.map((doc) => (
            <DocumentRow key={doc.path} document={doc} prefix={prefix} refresh={refresh} onUnauthorized={onUnauthorized} />
          ))}
        </Table>
      ) : data?.directories.length === 0 && <p>暂无文档</p>}
    </div>
  );
}

function DirectoryBranch({ name, ...props }: DirectoryProps & { name: string }) {
  const [open, setOpen] = useState(false);
  return (
    <details onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary>{name}</summary>
      {open && <Directory {...props} />}
    </details>
  );
}

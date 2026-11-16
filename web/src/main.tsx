import { useEffect, useState, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import {
  get,
  Unauthorized,
  type RequestList,
  type RequestDetail,
  type Capabilities,
} from "./api";
import "./style.css";

const display = (v: unknown) =>
  v === null || v === undefined || v === "" ? "—" : String(v);
const ms = (v: number | null) => (v === null ? "—" : `${v} ms`);
const date = (v: string) => new Date(v).toLocaleString();
function Table({
  headings,
  children,
}: {
  headings: string[];
  children: ReactNode;
}) {
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            {headings.map((h) => (
              <th key={h}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}
function Requests({ data }: { data: RequestList }) {
  const params = new URLSearchParams(location.search);
  const next = new URLSearchParams(params);
  next.set("cursor", data.next_cursor);
  return (
    <>
      <form
        className="filters"
        method="get"
        onSubmit={(e) => {
          e.preventDefault();
          const query = new URLSearchParams();
          new FormData(e.currentTarget).forEach((v, k) => {
            if (String(v)) query.set(k, String(v));
          });
          location.href = "/ui/requests?" + query;
        }}
      >
        {[
          ["client", "Client"],
          ["consumer_id", "消费者"],
          ["trace_id", "Trace ID"],
          ["since", "开始于（RFC3339）"],
        ].map(([name, label]) => (
          <label key={name}>
            {label}
            <input name={name} defaultValue={params.get(name) ?? ""} />
          </label>
        ))}
        <button type="submit">筛选</button>
        <a href="/ui/requests">重置</a>
      </form>
      {data.items.length === 0 ? (
        <p className="state">暂无符合条件的请求</p>
      ) : (
        <Table
          headings={[
            "开始时间",
            "Client",
            "能力 / 请求",
            "状态",
            "首包",
            "Token 输入 / 输出",
          ]}
        >
          {data.items.map((r) => (
            <tr key={r.id}>
              <td>{date(r.started_at)}</td>
              <td>{display(r.client)}</td>
              <td>
                <a href={"/ui/requests/" + encodeURIComponent(r.id)}>
                  {r.capability}
                  <small>{r.id}</small>
                </a>
              </td>
              <td>{r.status}</td>
              <td>{ms(r.first_output_ms)}</td>
              <td>
                {display(r.input_tokens)} / {display(r.output_tokens)}
              </td>
            </tr>
          ))}
        </Table>
      )}
      {data.next_cursor && (
        <a className="next" href={"/ui/requests?" + next}>
          下一页 →
        </a>
      )}
    </>
  );
}
function Detail({ data: { request: r, attempts } }: { data: RequestDetail }) {
  return (
    <>
      <a className="back" href="/ui/requests">
        ← 请求记录
      </a>
      <dl>
        {Object.entries({
          "请求 ID": r.id,
          Client: r.client,
          消费者: r.consumer_id,
          "Trace ID": r.trace_id,
          能力: r.capability,
          状态: r.status,
          输入协议: r.protocol_in,
          流式: r.stream ? "是" : "否",
          开始时间: date(r.started_at),
          结束时间: r.finished_at ? date(r.finished_at) : null,
          首包耗时: ms(r.first_output_ms),
          耗时: ms(r.duration_ms),
          "输入 token": r.input_tokens,
          "输出 token": r.output_tokens,
          用量状态: r.usage_status,
        }).map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd>{display(v)}</dd>
          </div>
        ))}
      </dl>
      <h2>尝试</h2>
      {attempts.length === 0 ? (
        <p className="state">暂无尝试记录</p>
      ) : (
        <Table
          headings={[
            "序号",
            "上游 / 模型",
            "协议",
            "Outcome",
            "HTTP",
            "错误",
            "首包",
            "耗时",
          ]}
        >
          {attempts.map((a) => (
            <tr key={a.seq}>
              <td>{a.seq}</td>
              <td>
                {a.upstream_id}
                <small>{display(a.upstream_model)}</small>
              </td>
              <td>{display(a.protocol_out)}</td>
              <td>{a.outcome}</td>
              <td>{display(a.http_status)}</td>
              <td>{display(a.error)}</td>
              <td>{ms(a.first_byte_ms)}</td>
              <td>{ms(a.duration_ms)}</td>
            </tr>
          ))}
        </Table>
      )}
    </>
  );
}
function CapabilityPage({ data }: { data: Capabilities }) {
  return (
    <>
      <h2>能力</h2>
      {data.capabilities.length === 0 ? (
        <p className="state">暂无能力配置</p>
      ) : (
        <Table headings={["名称", "类型", "候选上游 / 模型"]}>
          {data.capabilities.map((c) => (
            <tr key={c.name}>
              <td>{c.name}</td>
              <td>{c.kind}</td>
              <td>
                {c.candidates.map((v, i) => (
                  <div key={i}>
                    {v.upstream}
                    <small>{v.model}</small>
                  </div>
                ))}
              </td>
            </tr>
          ))}
        </Table>
      )}
      <h2>上游</h2>
      {data.upstreams.length === 0 ? (
        <p className="state">暂无上游配置</p>
      ) : (
        <Table
          headings={["名称", "地址", "协议", "密钥环境变量", "配置并发数"]}
        >
          {data.upstreams.map((u) => (
            <tr key={u.id}>
              <td>{u.id}</td>
              <td>{u.base_url}</td>
              <td>{u.protocol}</td>
              <td>{u.api_key_env}</td>
              <td>{u.max_concurrency}</td>
            </tr>
          ))}
        </Table>
      )}
    </>
  );
}
function App() {
  const path = location.pathname.replace(/\/$/, "");
  const capabilities = path === "/ui/capabilities";
  const id = path.startsWith("/ui/requests/")
    ? path.slice("/ui/requests/".length)
    : "";
  const known =
    capabilities || !!id || path === "/ui" || path === "/ui/requests";
  const [data, setData] = useState<ReactNode>(null);
  const [auth, setAuth] = useState(false);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    if (!known) return;
    const controller = new AbortController();
    setData(null);
    setError("");
    const load = async () => {
      if (capabilities)
        setData(
          <CapabilityPage
            data={await get<Capabilities>("capabilities", controller.signal)}
          />,
        );
      else if (id)
        setData(
          <Detail
            data={await get<RequestDetail>("requests/" + id, controller.signal)}
          />,
        );
      else
        setData(
          <Requests
            data={await get<RequestList>(
              "requests" + location.search,
              controller.signal,
            )}
          />,
        );
    };
    load()
      .then(() => setAuth(false))
      .catch((e) => {
        if (controller.signal.aborted) return;
        if (e instanceof Unauthorized) setAuth(true);
        else setError(e.message);
      });
    return () => controller.abort();
  }, [revision, capabilities, id, known]);
  return (
    <div className="layout">
      <aside>
        <a className="brand" href="/ui/">
          Gateway
        </a>
        <nav aria-label="主导航">
          <a
            href="/ui/requests"
            aria-current={!capabilities && known ? "page" : undefined}
          >
            请求记录
          </a>
          <a
            href="/ui/capabilities"
            aria-current={capabilities ? "page" : undefined}
          >
            能力
          </a>
        </nav>
      </aside>
      <main>
        <header>
          <h1>
            {capabilities
              ? "能力"
              : id
                ? "请求详情"
                : known
                  ? "请求记录"
                  : "页面未找到"}
          </h1>
        </header>
        {!known ? (
          <p>
            <a href="/ui/requests">返回请求记录</a>
          </p>
        ) : auth ? (
          <form
            className="login"
            onSubmit={(e) => {
              e.preventDefault();
              const token = new FormData(e.currentTarget).get(
                "token",
              ) as string;
              localStorage.setItem("gateway-token", token);
              setAuth(false);
              setRevision((v) => v + 1);
            }}
          >
            <h2>输入访问令牌</h2>
            <label>
              令牌
              <input
                name="token"
                type="password"
                required
                autoComplete="current-password"
              />
            </label>
            <button>连接</button>
          </form>
        ) : error ? (
          <div className="state" role="alert">
            <p>{error}</p>
            <button onClick={() => setRevision((v) => v + 1)}>重试</button>
          </div>
        ) : (
          (data ?? (
            <p className="state" role="status">
              加载中…
            </p>
          ))
        )}
      </main>
    </div>
  );
}
createRoot(document.getElementById("root")!).render(<App />);

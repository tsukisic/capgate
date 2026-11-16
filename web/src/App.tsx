import { useEffect, useState, type ReactNode } from "react";
import {
  get,
  Unauthorized,
  type RequestList,
  type RequestDetail,
  type Capabilities,
} from "./api";
import Requests from "./pages/Requests";
import Detail from "./pages/RequestDetail";
import CapabilityPage from "./pages/Capabilities";
import Token from "./pages/Token";
export function App({
  capabilities,
  id,
  known,
  title,
}: {
  capabilities: boolean;
  id: string;
  known: boolean;
  title: string;
}) {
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
          <h1>{title}</h1>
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

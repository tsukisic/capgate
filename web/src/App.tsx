import { useCallback, useEffect, useState, type ReactNode } from "react";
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
import Documents from "./pages/Documents";
export function App({
  capabilities,
  documents,
  id,
  known,
  title,
}: {
  capabilities: boolean;
  documents: boolean;
  id: string;
  known: boolean;
  title: string;
}) {
  const [data, setData] = useState<ReactNode>(null);
  const [auth, setAuth] = useState(false);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  const requireToken = useCallback(() => setAuth(true), []);
  useEffect(() => {
    if (!known || documents) return;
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
  }, [revision, capabilities, documents, id, known]);
  return (
    <div className="layout">
      <aside>
        <a className="brand" href="/ui/">
          CapGate
        </a>
        <nav aria-label="主导航">
          <a
            href="/ui/requests"
            aria-current={!capabilities && !documents && known ? "page" : undefined}
          >
            请求记录
          </a>
          <a
            href="/ui/capabilities"
            aria-current={capabilities ? "page" : undefined}
          >
            能力
          </a>
          <a href="/ui/documents" aria-current={documents ? "page" : undefined}>
            文档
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
          <Token onConnect={() => {
            setAuth(false);
            setRevision((v) => v + 1);
          }} />
        ) : documents ? (
          <Documents onUnauthorized={requireToken} />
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

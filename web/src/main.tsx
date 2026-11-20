import { createRoot } from "react-dom/client";
import { App } from "./App";
import "./style.css";
const path = location.pathname.replace(/\/$/, "");
const capabilities = path === "/ui/capabilities";
const documents = path === "/ui/documents";
const id = path.startsWith("/ui/requests/")
  ? path.slice("/ui/requests/".length)
  : "";
const known = capabilities || documents || !!id || path === "/ui" || path === "/ui/requests";
let title = "页面未找到";
if (capabilities) title = "能力";
else if (documents) title = "文档";
else if (id) title = "请求详情";
else if (known) title = "请求记录";
createRoot(document.getElementById("root")!).render(
  <App documents={documents} capabilities={capabilities} id={id} known={known} title={title} />,
);

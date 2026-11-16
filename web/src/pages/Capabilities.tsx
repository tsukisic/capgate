import type { Capabilities } from "../api";
import { Table } from "./shared";
export default function CapabilityPage({ data }: { data: Capabilities }) {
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

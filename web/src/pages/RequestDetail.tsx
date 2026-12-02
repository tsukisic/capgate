import type { RequestDetail } from "../api";
import { display, ms, date, Table } from "./shared";
export default function Detail({
  data: { request: r, attempts, children },
}: {
  data: RequestDetail;
}) {
  return (
    <>
      <a className="back" href="/ui/requests">
        ← 请求记录
      </a>
      <dl>
        {Object.entries({
          "请求 ID": r.id,
          Client: r.client,
          项目: r.project_id,
          消费者: r.consumer_id,
          调用方: r.caller_id,
          "Trace ID": r.trace_id,
          能力: r.capability,
          种类: r.kind,
          状态: r.status,
          拒绝原因: r.reject_reason,
          输入协议: r.protocol_in,
          流式: r.stream ? "是" : "否",
          开始时间: date(r.started_at),
          结束时间: r.finished_at ? date(r.finished_at) : null,
          首包耗时: ms(r.first_output_ms),
          耗时: ms(r.duration_ms),
          "输入 token": r.input_tokens,
          "缓存 token": r.cached_tokens,
          "推理 token": r.reasoning_tokens,
          "输出 token": r.output_tokens,
          "费用 (μ)": r.cost,
          用量状态: r.usage_status,
        }).map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd>{display(v)}</dd>
          </div>
        ))}
        {r.parent_request_id && (
          <div>
            <dt>父请求</dt>
            <dd>
              <a href={"/ui/requests/" + encodeURIComponent(r.parent_request_id)}>
                {r.parent_request_id}
              </a>
            </dd>
          </div>
        )}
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
      {children.length > 0 && (
        <>
          <h2>子请求</h2>
          <Table headings={["开始时间", "能力 / 请求", "状态", "输入 token"]}>
            {children.map((child) => (
              <tr key={child.id}>
                <td>{date(child.started_at)}</td>
                <td>
                  <a href={"/ui/requests/" + encodeURIComponent(child.id)}>
                    {child.capability}
                    <small>{child.id}</small>
                  </a>
                </td>
                <td>{child.status}</td>
                <td>{display(child.input_tokens)}</td>
              </tr>
            ))}
          </Table>
        </>
      )}
    </>
  );
}

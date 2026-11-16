import type { RequestDetail } from "../api";
import { display, ms, date, Table } from "./shared";
export default function Detail({
  data: { request: r, attempts },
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

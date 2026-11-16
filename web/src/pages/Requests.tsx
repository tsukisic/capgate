import type { RequestList } from "../api";
import { display, ms, date, Table } from "./shared";
export default function Requests({ data }: { data: RequestList }) {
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

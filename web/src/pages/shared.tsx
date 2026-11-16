import type { ReactNode } from "react";
export const display = (v: unknown) =>
  v === null || v === undefined || v === "" ? "—" : String(v);
export const ms = (v: number | null) => (v === null ? "—" : `${v} ms`);
export const date = (v: string) => new Date(v).toLocaleString();
export function Table({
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

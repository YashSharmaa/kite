import { Fragment } from "react";

/** Splits a key into where it is kept and what it is: `system:SCHEMA.table/id`, `prefix_hash`, or as it is. */
function parts(value: string): { where: string; id: string } {
  const record = /^([\w-]+:[^/\s]+\/)(.+)$/.exec(value);
  if (record) return { where: record[1]!, id: record[2]! };
  const golden = /^([a-z]+_[a-z]+_)([0-9a-f]{12,})$/.exec(value);
  if (golden) return { where: golden[1]!, id: golden[2]! };
  const scheme = /^([a-z_]+:)(.+)$/.exec(value);
  if (scheme) return { where: scheme[1]!, id: scheme[2]! };
  return { where: "", id: value };
}

/** A stable key, set as a small catalogue number. The whole key is always there for copying and for screen readers. */
export function Key({ value, label = "Key" }: { readonly value: string; readonly label?: string }) {
  const { where, id } = parts(value);
  return (
    <span className="key" title={value} translate="no">
      <span className="visually-hidden">{label}: </span>
      {where && <span className="key__where">{where}</span>}
      <span className="key__id">
        {id.split("#").map((part, i) => (
          <Fragment key={i}>
            {i > 0 && (
              <>
                <wbr />#
              </>
            )}
            {part}
          </Fragment>
        ))}
      </span>
    </span>
  );
}

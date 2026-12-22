import type { H2Trust } from "@/lib/h2api";
import { HW2_COLOR } from "@/components/h2/readiness-ring";

// What the badge beside it means: why it was withheld, or exactly what it covers.
export function TrustNote({ trust }: { trust?: H2Trust }) {
  if (!trust) return null;
  return (
    <div
      style={{
        font: "400 12px 'DM Sans', sans-serif",
        color: HW2_COLOR.muted,
        lineHeight: 1.5,
        marginTop: 8,
        overflowWrap: "anywhere",
      }}
    >
      {trust.state === "demoted" && (
        <div style={{ color: HW2_COLOR.bad }}>
          This answer was certified before and no longer is.
        </div>
      )}
      {trust.reasons.length > 0 && (
        <ul style={{ margin: 0, paddingLeft: 18 }}>
          {trust.reasons.map((r) => (
            <li key={r}>{r}</li>
          ))}
        </ul>
      )}
      {trust.state === "certified" && trust.definition && <div>{trust.definition}</div>}
      {trust.limits.map((l) => (
        <div key={l} style={{ color: HW2_COLOR.warn }}>
          {l}
        </div>
      ))}
    </div>
  );
}

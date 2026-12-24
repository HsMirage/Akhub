import { MEDIA_CAPABILITY_LABELS, MEDIA_CAPABILITY_META, type MediaCapability } from "../lib/types";
import "../styles/model-dialog.css";

const IMAGE_CAPS = MEDIA_CAPABILITY_META.filter((item) => item.group === "image");
const VIDEO_CAPS = MEDIA_CAPABILITY_META.filter((item) => item.group === "video");

export function normalizeMediaCapabilities(
  caps: MediaCapability[] | null | undefined,
): MediaCapability[] | null {
  if (caps == null) return null;
  const set = new Set<MediaCapability>(caps);
  return MEDIA_CAPABILITY_META.map((item) => item.value).filter((value) => set.has(value));
}

export function mediaCapabilitiesEqual(
  a: MediaCapability[] | null | undefined,
  b: MediaCapability[] | null | undefined,
): boolean {
  const na = normalizeMediaCapabilities(a);
  const nb = normalizeMediaCapabilities(b);
  if (na === null || nb === null) return na === nb;
  if (na.length !== nb.length) return false;
  return na.every((item, idx) => item === nb[idx]);
}

export function formatMediaCapabilitiesTitle(
  caps: MediaCapability[],
  prefix?: string,
): string {
  const labels = caps.map((cap) => MEDIA_CAPABILITY_LABELS[cap] ?? cap);
  const body = labels.length > 0 ? labels.join("、") : "已禁用全部";
  return prefix ? `${prefix}：${body}` : body;
}

interface MediaCapabilitiesEditorProps {
  mode: "account" | "model";
  value: MediaCapability[] | null;
  inherited?: MediaCapability[] | null;
  onChange: (next: MediaCapability[] | null) => void;
  compact?: boolean;
  disabled?: boolean;
}

export function MediaCapabilitiesEditor({
  mode,
  value,
  inherited = null,
  onChange,
  compact = false,
  disabled = false,
}: MediaCapabilitiesEditorProps) {
  const isExplicit = value !== null;
  const effectiveList = isExplicit ? value : (inherited ?? []);
  const selected = new Set<MediaCapability>(effectiveList);

  const toggleCap = (cap: MediaCapability) => {
    if (disabled) return;
    const base = new Set<MediaCapability>(isExplicit ? value : (inherited ?? []));
    if (base.has(cap)) {
      base.delete(cap);
    } else {
      base.add(cap);
    }
    const ordered = MEDIA_CAPABILITY_META.map((item) => item.value).filter((item) =>
      base.has(item),
    );
    onChange(ordered);
  };

  const resetLabel = mode === "account" ? "自动" : "沿用账号";
  const explicitLabel = mode === "account" ? "自定义" : "覆盖";

  const hintText = !isExplicit
    ? mode === "account"
      ? "按协议自动转发，点击选项改为自定义。"
      : inherited === null
        ? "沿用账号设置，点击选项单独覆盖。"
        : inherited.length === 0
          ? "账号已禁用全部媒体端点，点击可单独覆盖。"
          : `沿用：${inherited.map((c) => MEDIA_CAPABILITY_LABELS[c] ?? c).join("、")}`
    : value.length === 0
      ? "已禁用全部生图与视频端点。"
      : null;

  return (
    <div className={`media-caps-editor${compact ? " media-caps-compact" : ""}`}>
      <div className="media-caps-head">
        <div className="media-caps-mode" role="group" aria-label="媒体能力配置模式">
          <button
            type="button"
            className={`media-caps-mode-btn${!isExplicit ? " is-active" : ""}`}
            onClick={() => onChange(null)}
            disabled={disabled}
          >
            {resetLabel}
          </button>
          <button
            type="button"
            className={`media-caps-mode-btn${isExplicit ? " is-active" : ""}`}
            onClick={() => {
              if (!isExplicit) {
                onChange(inherited ? [...inherited] : []);
              }
            }}
            disabled={disabled}
          >
            {explicitLabel}
          </button>
        </div>
        {isExplicit && (
          <button
            type="button"
            className="link-button model-edit-inline-link"
            onClick={() => onChange(null)}
            disabled={disabled}
          >
            {mode === "account" ? "恢复自动" : "恢复沿用"}
          </button>
        )}
      </div>

      {hintText && <div className="media-caps-hint">{hintText}</div>}

      <div className="media-caps-groups">
        <div className="media-caps-group">
          <span className="media-caps-group-label">生图</span>
          <div className="media-caps-chips">
            {IMAGE_CAPS.map((item) => {
              const active = selected.has(item.value);
              return (
                <button
                  key={item.value}
                  type="button"
                  className={`media-cap-chip${active ? " is-selected" : ""}${!isExplicit ? " is-inherited" : ""}`}
                  aria-pressed={isExplicit ? active : false}
                  title={item.hint}
                  onClick={() => toggleCap(item.value)}
                  disabled={disabled}
                >
                  {item.label}
                </button>
              );
            })}
          </div>
        </div>
        <div className="media-caps-group">
          <span className="media-caps-group-label">视频</span>
          <div className="media-caps-chips">
            {VIDEO_CAPS.map((item) => {
              const active = selected.has(item.value);
              return (
                <button
                  key={item.value}
                  type="button"
                  className={`media-cap-chip${active ? " is-selected" : ""}${!isExplicit ? " is-inherited" : ""}`}
                  aria-pressed={isExplicit ? active : false}
                  title={item.hint}
                  onClick={() => toggleCap(item.value)}
                  disabled={disabled}
                >
                  {item.label}
                </button>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
}

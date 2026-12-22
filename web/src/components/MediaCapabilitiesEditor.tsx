import { MEDIA_CAPABILITY_LABELS, MEDIA_CAPABILITY_META, type MediaCapability } from "../lib/types";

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
  const body = labels.length > 0 ? labels.join("、") : "空（拒绝所有媒体端点）";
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

  const resetLabel = mode === "account" ? "自动推测（默认）" : "继承账号级";
  const explicitLabel = mode === "account" ? "显式声明" : "模型独立覆盖";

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
            className="link-button"
            style={{ fontSize: 11.5 }}
            onClick={() => onChange(null)}
            disabled={disabled}
          >
            {mode === "account" ? "恢复自动推测" : "恢复继承账号"}
          </button>
        )}
      </div>

      {!isExplicit && (
        <div className="field-hint">
          {mode === "account"
            ? "未显式声明时按首选协议推测，仅做同协议原生转发；点击下方任一能力即切换为显式声明并启用对应跨协议适配。"
            : inherited === null
              ? "当前继承账号级（自动推测）；点击下方任一能力可为该模型单独覆盖媒体能力。"
              : inherited.length === 0
                ? "当前继承账号级（显式空集合，拒绝媒体端点）；点击下方能力可单独覆盖。"
                : `当前继承账号级（${inherited.map((c) => MEDIA_CAPABILITY_LABELS[c] ?? c).join("、")}）；点击下方能力可单独覆盖。`}
        </div>
      )}

      {isExplicit && value.length === 0 && (
        <div className="field-hint">
          已显式声明为空集合：混合调度池中会过滤此{mode === "account" ? "账号" : "模型"}的全部生图与视频请求，防止错打 404。
        </div>
      )}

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
                  title={`${item.label}（${item.value}）：${item.hint}`}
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
                  title={`${item.label}（${item.value}）：${item.hint}`}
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

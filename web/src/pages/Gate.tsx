/** 首次设置与登录。 */
import { useEffect, useRef, useState } from "react";
import { ApiError, api } from "../lib/api";
import { MIN_PASSWORD_LENGTH, USERNAME_STORAGE_KEY } from "../lib/policy";
import { Button, Field } from "../components/ui";
import { IconAlert, IconInfo } from "../components/Icons";

export function Gate({
  needsSetup,
  masterKeyFromEnv,
  notice,
}: {
  needsSetup: boolean;
  masterKeyFromEnv: boolean;
  notice?: string | null;
}) {
  const [fieldError, setFieldError] = useState<string | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [showPassword, setShowPassword] = useState(false);
  const [capsLock, setCapsLock] = useState(false);
  const [passwordDraft, setPasswordDraft] = useState("");
  const formRef = useRef<HTMLFormElement>(null);
  const [dataDir, setDataDir] = useState<string | null>(null);

  useEffect(() => {
    if (!needsSetup) return;
    api
      .setupStatus()
      .then((status) => setDataDir(status.data_dir))
      .catch(() => setDataDir(null));
  }, [needsSetup]);

  const passwordDraftLength = [...passwordDraft].length;
  const liveLengthError =
    needsSetup && passwordDraftLength > 0 && passwordDraftLength < MIN_PASSWORD_LENGTH
      ? `至少 ${MIN_PASSWORD_LENGTH} 个字符（当前 ${passwordDraftLength}）`
      : null;

  const submit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const username = String(data.get("username") ?? "").trim();
    const password = String(data.get("password") ?? "");
    const setupToken = String(data.get("setup_token") ?? "").trim();

    if (needsSetup && [...password].length < MIN_PASSWORD_LENGTH) {
      setFieldError(`密码至少 ${MIN_PASSWORD_LENGTH} 个字符`);
      setFormError(null);
      formRef.current?.querySelector<HTMLInputElement>('input[name="password"]')?.focus();
      return;
    }

    setBusy(true);
    setFormError(null);
    setFieldError(null);
    try {
      if (needsSetup) {
        await api.setup(username, password, setupToken);
      } else {
        await api.login(username, password);
      }
      localStorage.setItem(USERNAME_STORAGE_KEY, username);
      // 真实刷新以便浏览器密码管理器识别本次登录提交。
      window.location.reload();
    } catch (cause) {
      setFormError(cause instanceof ApiError ? cause.message : "操作失败");
      setBusy(false);
      formRef.current?.querySelector<HTMLInputElement>('input[name="username"]')?.focus();
    }
  };

  return (
    <div className="gate">
      <form className="gate-card" autoComplete="on" onSubmit={submit} ref={formRef}>
        <div className="gate-head">
          <div className="brand-mark brand-mark-lg">A</div>
          <h1>{needsSetup ? "初始化管理员" : "登录 Akhub"}</h1>
        </div>

        {notice && (
          <div className="callout callout-info" role="status">
            <IconInfo size={15} />
            <span>{notice}</span>
          </div>
        )}

        {formError && (
          <div className="callout callout-danger" role="alert">
            <IconAlert size={15} />
            <span>{formError}</span>
          </div>
        )}

        <div className="stack">
          {needsSetup && (
            <Field
              label="设置口令"
              hint={
                <>
                  见启动日志或 <code>{dataDir ? `${dataDir}/setup-token` : "数据目录/setup-token"}</code>
                </>
              }
            >
              {(id) => (
                <input
                  id={id}
                  name="setup_token"
                  className="input mono"
                  autoComplete="off"
                  autoCapitalize="none"
                  spellCheck={false}
                  autoFocus
                  required
                />
              )}
            </Field>
          )}

          <Field
            label="用户名"
            hint={needsSetup ? "创建后不可修改" : undefined}
          >
            {(id) => (
              <input
                id={id}
                name="username"
                className="input"
                defaultValue="admin"
                autoComplete="username"
                autoCapitalize="none"
                spellCheck={false}
                autoFocus={!needsSetup}
                required
              />
            )}
          </Field>

          <Field
            label="密码"
            hint={needsSetup && !liveLengthError ? `至少 ${MIN_PASSWORD_LENGTH} 个字符` : undefined}
            error={fieldError ?? liveLengthError ?? undefined}
          >
            {(id) => (
              <div className="input-affix">
                <input
                  id={id}
                  name="password"
                  className="input"
                  type={showPassword ? "text" : "password"}
                  autoComplete={needsSetup ? "new-password" : "current-password"}
                  required
                  onChange={(event) => {
                    setPasswordDraft(event.target.value);
                    if (fieldError) setFieldError(null);
                  }}
                  onKeyUp={(event) => setCapsLock(event.getModifierState("CapsLock"))}
                  onKeyDown={(event) => setCapsLock(event.getModifierState("CapsLock"))}
                />
                <button
                  type="button"
                  className="input-affix-button"
                  aria-label={showPassword ? "隐藏密码" : "显示密码"}
                  aria-pressed={showPassword}
                  onClick={() => setShowPassword((current) => !current)}
                >
                  {showPassword ? "隐藏" : "显示"}
                </button>
              </div>
            )}
          </Field>

          {capsLock && (
            <div className="field-hint caps-hint" role="status">
              <IconAlert size={13} /> 大写锁定已开启
            </div>
          )}

          <Button type="submit" variant="primary" className="gate-submit" disabled={busy}>
            {busy ? (
              <>
                <span className="spinner spinner-sm" aria-hidden="true" />
                处理中…
              </>
            ) : needsSetup ? (
              "创建管理员"
            ) : (
              "登录"
            )}
          </Button>
        </div>

        {needsSetup && (
          <p className="gate-foot">
            主密钥：{masterKeyFromEnv ? "环境变量 AKHUB_MASTER_KEY" : "master.key"}，丢失后无法恢复已保存密钥
          </p>
        )}
      </form>
    </div>
  );
}

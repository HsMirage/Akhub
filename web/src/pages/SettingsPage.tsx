/** 设置页：按页签分区的运行参数、站点凭据、存储维护、安全与备份。 */
import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { api } from "../lib/api";
import type { Data, DataPatch } from "../lib/store";
import type { Route } from "../routes";
import type {
  DownstreamPreviewBlock,
  DownstreamPricing,
  NewApiSite,
  Settings,
  SettingsNumericField,
  SettingsPatch,
  StorageMaintenanceAction,
  StorageStatsResponse,
  Sub2ApiSite,
} from "../lib/types";
import { formatBytes, humanizeSeconds, validateMultiplier } from "../lib/format";
import { MIN_PASSWORD_LENGTH, USERNAME_STORAGE_KEY } from "../lib/policy";
import {
  Badge,
  Button,
  ConfirmDialog,
  Field,
  InfoTip,
  Segmented,
  Skeleton,
  useToast,
} from "../components/ui";

type SettingsTab = "runtime" | "downstream" | "sites" | "storage" | "security";

const SETTINGS_TABS: { value: SettingsTab; label: string }[] = [
  { value: "runtime", label: "运行参数" },
  { value: "downstream", label: "下游定价门控" },
  { value: "sites", label: "站点凭据" },
  { value: "storage", label: "存储与维护" },
  { value: "security", label: "安全、备份与关于" },
];

const SETTING_FIELDS: readonly {
  key: SettingsNumericField;
  label: string;
  unit: string;
  /** 常用档位：点一下顶替手输原始数字。 */
  presets: number[];
  hint?: string;
}[] = [
  {
    key: "request_timeout_secs",
    label: "普通请求 / 流开始超时",
    unit: "秒",
    presets: [300, 600, 1800],
    hint: "普通请求限总时长；推理流只限排队到开始输出，不截断长思考。",
  },
  {
    key: "stream_idle_timeout_secs",
    label: "流式空闲超时",
    unit: "秒",
    presets: [60, 180, 300],
    hint: "仅在收到真实上游字节时重置（心跳帧不续命）；超时结束本轮。",
  },
  {
    key: "client_gone_drain_secs",
    label: "客户端断开后读完上游时限",
    unit: "秒",
    presets: [0, 30, 60, 120],
    hint: "0 = 立刻放弃；非 0 时继续读完流以补采真实 Token 用量。",
  },
  {
    key: "max_request_bytes",
    label: "请求体上限",
    unit: "bytes",
    presets: [8 * 1024 * 1024, 32 * 1024 * 1024, 64 * 1024 * 1024],
  },
  {
    key: "retention_days",
    label: "请求元数据保留",
    unit: "天",
    presets: [0, 7, 30, 90],
    hint: "0 = 不保留历史明细",
  },
  {
    key: "response_state_days",
    label: "Responses 状态保留",
    unit: "天",
    presets: [0, 7, 30],
    hint: "0 = 只存最小定位映射（正文已启用透明 Gzip 压缩）",
  },
  {
    key: "shutdown_grace_secs",
    label: "关闭服务时的在途等待上限",
    unit: "秒",
    presets: [60, 180, 600],
    hint: "需重启生效",
  },
  {
    key: "multiplier_refresh_secs",
    label: "自动倍率刷新间隔",
    unit: "秒",
    presets: [300, 900, 3600],
  },
  {
    key: "model_sync_secs",
    label: "模型同步间隔",
    unit: "秒",
    presets: [900, 1800, 3600],
  },
];

type SettingsForm = Record<SettingsNumericField, string>;

function settingsToForm(settings: Settings): SettingsForm {
  return {
    request_timeout_secs: String(settings.request_timeout_secs),
    stream_idle_timeout_secs: String(settings.stream_idle_timeout_secs),
    client_gone_drain_secs: String(settings.client_gone_drain_secs ?? 60),
    max_request_bytes: String(settings.max_request_bytes),
    retention_days: String(settings.retention_days),
    response_state_days: String(settings.response_state_days),
    shutdown_grace_secs: String(settings.shutdown_grace_secs),
    multiplier_refresh_secs: String(settings.multiplier_refresh_secs),
    model_sync_secs: String(settings.model_sync_secs),
  };
}

function formatSettingValue(key: SettingsNumericField, value: number): string {
  if (key === "max_request_bytes") return `${formatBytes(value)}（${value.toLocaleString()} bytes）`;
  const unit = SETTING_FIELDS.find((field) => field.key === key)?.unit ?? "";
  return `${value.toLocaleString()} ${unit}`;
}

/** 把原始数值翻译成人类可读的档位标签。 */
function humanizeSetting(key: SettingsNumericField, value: number): string {
  if (key === "max_request_bytes") return formatBytes(value);
  if (key === "retention_days" || key === "response_state_days") {
    return value === 0 ? "不保留" : `${value} 天`;
  }
  if (key === "client_gone_drain_secs" && value === 0) return "立即放弃";
  return humanizeSeconds(value);
}

function parseSettingNumber(raw: string): number | null {
  const text = raw.trim();
  if (!text) return null;
  const value = Number(text);
  return Number.isSafeInteger(value) ? value : null;
}

function buildSettingsPatch(form: SettingsForm, settings: Settings): SettingsPatch {
  const values: SettingsPatch = {};
  for (const field of SETTING_FIELDS) {
    const value = parseSettingNumber(form[field.key]);
    const current = field.key === "client_gone_drain_secs" ? (settings.client_gone_drain_secs ?? 60) : settings[field.key];
    if (value !== null && value !== current) values[field.key] = value;
  }
  return values;
}

export function Settings({
  data,
  patch,
  refreshSoon,
  navigate,
  onOpenVersion,
}: {
  data: Data;
  patch: DataPatch;
  refreshSoon: () => void;
  navigate?: (route: Route, params?: Record<string, string>) => void;
  onOpenVersion?: () => void;
}) {
  const toast = useToast();
  const settings = data.settings;
  const [tab, setTab] = useState<SettingsTab>("runtime");
  const [storageInfo, setStorageInfo] = useState<StorageStatsResponse | null>(null);
  const [storageLoading, setStorageLoading] = useState(false);
  const [maintBusy, setMaintBusy] = useState<string | null>(null);

  const loadStorage = useCallback(async () => {
    setStorageLoading(true);
    try {
      const res = await api.storageStats();
      setStorageInfo(res);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "读取存储统计失败");
    } finally {
      setStorageLoading(false);
    }
  }, [toast]);

  useEffect(() => {
    if (tab === "storage") void loadStorage();
  }, [tab, loadStorage]);

  const runMaintenance = async (action: StorageMaintenanceAction) => {
    setMaintBusy(action);
    try {
      const res = await api.runStorageMaintenance(action);
      setStorageInfo((prev) => ({
        storage: res.storage,
        sticky_bindings: prev?.sticky_bindings ?? data.overview.sticky_bindings,
      }));
      toast.success(res.result.detail);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "执行维护失败");
    } finally {
      setMaintBusy(null);
    }
  };

  const clearAllSticky = async () => {
    setMaintBusy("sticky");
    try {
      const res = await api.clearSticky();
      setStorageInfo((prev) => (prev ? { ...prev, sticky_bindings: res.remaining } : prev));
      toast.success(res.notice);
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "清空粘性失败");
    } finally {
      setMaintBusy(null);
    }
  };

  const [settingsForm, setSettingsForm] = useState<SettingsForm>(() => settingsToForm(settings));
  const [settingsSaving, setSettingsSaving] = useState(false);
  // 后端没有 whoami 接口；登录/首次设置成功时把用户名记在本地，避免显示错误的默认值。
  const [adminUsername, setAdminUsername] = useState(
    () => localStorage.getItem(USERNAME_STORAGE_KEY) ?? "admin",
  );
  const [currentPassword, setCurrentPassword] = useState("");
  const [newPassword, setNewPassword] = useState("");
  const [confirmPassword, setConfirmPassword] = useState("");
  const [passwordSaving, setPasswordSaving] = useState(false);
  const [showCurrentPassword, setShowCurrentPassword] = useState(false);
  const [showNewPassword, setShowNewPassword] = useState(false);
  const [confirmZero, setConfirmZero] = useState(false);
  const [pendingRestart, setPendingRestart] = useState<string[]>([]);

  // 备份恢复或后台刷新会更新服务端 settings。只有用户当前没有改动时才跟随刷新，
  // 否则静默丢掉正在编辑的内容（自动刷新开启时尤其明显）。
  const lastServerForm = useRef(settingsToForm(settings));
  useEffect(() => {
    const next = settingsToForm(settings);
    const previousServer = lastServerForm.current;
    lastServerForm.current = next;
    setSettingsForm((current) =>
      JSON.stringify(current) === JSON.stringify(previousServer) ? next : current,
    );
  }, [settings]);

  const settingValidation = useMemo(() => {
    const errors: Partial<Record<SettingsNumericField, string>> = {};
    for (const field of SETTING_FIELDS) {
      const raw = settingsForm[field.key].trim();
      const value = parseSettingNumber(raw);
      const limit = settings.limits[field.key];
      if (!raw || value === null) {
        errors[field.key] = "请输入整数";
      } else if (limit && (value < limit.min || value > limit.max)) {
        errors[field.key] = `必须在 ${formatSettingValue(field.key, limit.min)} 至 ${formatSettingValue(field.key, limit.max)} 之间`;
      }
    }
    return errors;
  }, [settings, settingsForm]);

  const settingsPatch = useMemo(
    () => buildSettingsPatch(settingsForm, settings),
    [settings, settingsForm],
  );
  const hasSettingsChanges = Object.keys(settingsPatch).length > 0;
  const settingsInvalid = Object.keys(settingValidation).length > 0;

  const resetSettings = () => setSettingsForm(settingsToForm(settings));

  const applySettingsPatch = async () => {
    setSettingsSaving(true);
    try {
      const updated = await api.updateSettings(settingsPatch);
      setSettingsForm(settingsToForm(updated));
      const changedRequiringRestart = SETTING_FIELDS.filter(
        (field) =>
          Object.prototype.hasOwnProperty.call(settingsPatch, field.key) &&
          updated.restart_required.includes(field.key),
      ).map((field) => field.label);
      setPendingRestart(changedRequiringRestart);
      if (changedRequiringRestart.length > 0) {
        toast.success(`系统设置已保存；${changedRequiringRestart.join("、")}将在下次重启生效`);
      } else {
        toast.success("系统设置已保存并立即生效");
      }
      // 写接口返回的就是保存后的设置：本地直接采纳，"未保存"提示不会
      // 因为等待全量刷新而虚留一下。其余视图交给后台刷新。
      patch((current) => ({ ...current, settings: updated }));
      refreshSoon();
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存设置失败");
    } finally {
      setSettingsSaving(false);
    }
  };

  const saveSettings = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (settingsSaving || settingsInvalid || !hasSettingsChanges) return;
    // 把保留期改为 0 会停止写入不可逆的历史口径，先要求二次确认。
    if (settingsPatch.retention_days === 0 || settingsPatch.response_state_days === 0) {
      setConfirmZero(true);
      return;
    }
    await applySettingsPatch();
  };

  // 有未保存修改时提醒离开（浏览器刷新/关闭标签页）。
  useEffect(() => {
    if (!hasSettingsChanges) return;
    const onBeforeUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = "";
    };
    window.addEventListener("beforeunload", onBeforeUnload);
    return () => window.removeEventListener("beforeunload", onBeforeUnload);
  }, [hasSettingsChanges]);

  const newPasswordError =
    newPassword.length > 0 && newPassword.length < MIN_PASSWORD_LENGTH
      ? `新密码至少需要 ${MIN_PASSWORD_LENGTH} 个字符`
      : undefined;
  const confirmPasswordError =
    confirmPassword.length > 0 && confirmPassword !== newPassword
      ? "两次输入的新密码不一致"
      : undefined;
  const passwordInvalid =
    !currentPassword ||
    !newPassword ||
    !confirmPassword ||
    newPassword.length < MIN_PASSWORD_LENGTH ||
    newPassword !== confirmPassword;
  const passwordStrength = (() => {
    let score = 0;
    if (newPassword.length >= MIN_PASSWORD_LENGTH) score++;
    if (newPassword.length >= 16) score++;
    if (/[a-z]/.test(newPassword) && /[A-Z]/.test(newPassword)) score++;
    if (/\d/.test(newPassword)) score++;
    if (/[^A-Za-z0-9]/.test(newPassword)) score++;
    return Math.min(4, score);
  })();
  const passwordStrengthLabel = ["太弱", "偏弱", "一般", "较强", "很强"][passwordStrength];

  const changePassword = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (passwordSaving || passwordInvalid) return;
    setPasswordSaving(true);
    try {
      const result = await api.changePassword(currentPassword, newPassword);
      setAdminUsername(result.username || "admin");
      setCurrentPassword("");
      setNewPassword("");
      setConfirmPassword("");
      toast.success("管理员密码已更新");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "修改密码失败");
    } finally {
      setPasswordSaving(false);
    }
  };

  // 站点级 New API 凭据：一个 Base URL 配一次，账号自动继承（§6.4）。
  const [sites, setSites] = useState<NewApiSite[]>([]);
  const [siteBaseUrl, setSiteBaseUrl] = useState("");
  const [siteUserId, setSiteUserId] = useState("");
  const [siteToken, setSiteToken] = useState("");
  const [siteSaving, setSiteSaving] = useState(false);
  const [deletingSite, setDeletingSite] = useState<string | null>(null);
  const [confirmSite, setConfirmSite] = useState<NewApiSite | null>(null);

  const loadSites = async () => {
    try {
      const result = await api.newApiSites();
      setSites(result.sites);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "读取站点凭据失败");
    }
  };

  // Sub2API 站点级登录会话凭据：用于开启「模型广场需登录」或关闭模型广场的上游自动续期同步单价。
  const [sub2Sites, setSub2Sites] = useState<Sub2ApiSite[]>([]);
  const [sub2BaseUrl, setSub2BaseUrl] = useState("");
  const [sub2RefreshToken, setSub2RefreshToken] = useState("");
  const [sub2AccessToken, setSub2AccessToken] = useState("");
  const [sub2AliasUrls, setSub2AliasUrls] = useState("");
  const [sub2AliasUrlsDirty, setSub2AliasUrlsDirty] = useState(false);
  const [sub2Saving, setSub2Saving] = useState(false);
  const [testingSub2Site, setTestingSub2Site] = useState<string | null>(null);
  const [deletingSub2Site, setDeletingSub2Site] = useState<string | null>(null);
  const [confirmSub2Site, setConfirmSub2Site] = useState<Sub2ApiSite | null>(null);
  const sub2SitesSeqRef = useRef(0);
  const sub2FormRef = useRef({ baseUrl: "", aliasDirty: false, editSeq: 0 });

  const loadSub2Sites = async () => {
    const seq = ++sub2SitesSeqRef.current;
    try {
      const result = await api.sub2ApiSites();
      if (seq !== sub2SitesSeqRef.current) return;
      setSub2Sites(result.sites);
    } catch (cause) {
      if (seq !== sub2SitesSeqRef.current) return;
      toast.error(cause instanceof Error ? cause.message : "读取 Sub2API 站点会话失败");
    }
  };

  // 下游 Sub2API 定价门控配置与快照状态。
  const [downstream, setDownstream] = useState<DownstreamPricing | null>(null);
  const [dsEnabled, setDsEnabled] = useState(false);
  const [dsBaseUrl, setDsBaseUrl] = useState("");
  const [dsAllowPrivate, setDsAllowPrivate] = useState(false);
  const [dsRefreshSecs, setDsRefreshSecs] = useState("300");
  const [dsMaxStaleSecs, setDsMaxStaleSecs] = useState("3600");
  const [dsCnyPerUsd, setDsCnyPerUsd] = useState("7.2");
  const [dsPeakOffset, setDsPeakOffset] = useState("8");
  const [dsFailClosedMissing, setDsFailClosedMissing] = useState(true);
  const [dsFailClosedStale, setDsFailClosedStale] = useState(true);
  const [dsAdminToken, setDsAdminToken] = useState("");
  const [dsSaving, setDsSaving] = useState(false);
  const [dsRefreshing, setDsRefreshing] = useState(false);
  const [dsLoaded, setDsLoaded] = useState(false);
  const [dsLoadError, setDsLoadError] = useState<string | null>(null);

  const applyDownstreamDto = (dto: DownstreamPricing) => {
    setDownstream(dto);
    setDsEnabled(dto.enabled);
    setDsBaseUrl(dto.base_url);
    setDsAllowPrivate(dto.allow_private_network);
    setDsRefreshSecs(String(dto.refresh_secs));
    setDsMaxStaleSecs(String(dto.max_stale_secs));
    setDsCnyPerUsd(dto.cny_per_usd);
    setDsPeakOffset(String(dto.peak_tz_offset_hours));
    setDsFailClosedMissing(dto.fail_closed_on_missing_price ?? true);
    setDsFailClosedStale(dto.fail_closed_on_stale ?? true);
  };

  const loadDownstream = useCallback(async () => {
    setDsLoadError(null);
    try {
      const dto = await api.downstreamPricing();
      applyDownstreamDto(dto);
      setDsLoaded(true);
    } catch (cause) {
      const msg = cause instanceof Error ? cause.message : "读取下游定价配置失败";
      setDsLoadError(msg);
      toast.error(msg);
    }
  }, [toast]);

  useEffect(() => {
    if (tab === "downstream") void loadDownstream();
  }, [tab, loadDownstream]);

  const dsRateErr = validateMultiplier(dsCnyPerUsd);
  const dsRefreshNum = Number(dsRefreshSecs);
  const dsRefreshErr =
    Number.isInteger(dsRefreshNum) && dsRefreshNum >= 30 && dsRefreshNum <= 3600
      ? null
      : "必须在 30 到 3600 之间";
  const dsStaleNum = Number(dsMaxStaleSecs);
  const dsStaleErr =
    Number.isInteger(dsStaleNum) && dsStaleNum >= 60 && dsStaleNum <= 86400
      ? null
      : "必须在 60 到 86400 之间";
  const dsOffsetNum = Number(dsPeakOffset);
  const dsOffsetErr =
    Number.isInteger(dsOffsetNum) && dsOffsetNum >= -12 && dsOffsetNum <= 14
      ? null
      : "必须在 -12 到 14 之间";
  const dsUrlErr =
    dsEnabled && !dsBaseUrl.trim() ? "启用下游定价门控时必须填写 Sub2API 地址" : null;
  const dsInvalid = !!dsRateErr || !!dsRefreshErr || !!dsStaleErr || !!dsOffsetErr || !!dsUrlErr;

  const saveDownstream = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!dsLoaded || dsSaving || dsInvalid) return;
    setDsSaving(true);
    try {
      const updated = await api.updateDownstreamPricing({
        enabled: dsEnabled,
        base_url: dsBaseUrl.trim(),
        allow_private_network: dsAllowPrivate,
        refresh_secs: dsRefreshNum,
        max_stale_secs: dsStaleNum,
        cny_per_usd: dsCnyPerUsd.trim(),
        peak_tz_offset_hours: dsOffsetNum,
        fail_closed_on_missing_price: dsFailClosedMissing,
        fail_closed_on_stale: dsFailClosedStale,
        ...(dsAdminToken.trim() ? { admin_token: dsAdminToken.trim() } : {}),
      });
      setDsAdminToken("");
      applyDownstreamDto(updated);
      refreshSoon();
      toast.success(dsEnabled ? "下游定价配置已保存，正在刷新价格快照" : "下游定价门控已保存并关闭");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存下游定价配置失败");
    } finally {
      setDsSaving(false);
    }
  };

  const clearDownstreamToken = async () => {
    if (!dsLoaded || dsSaving) return;
    setDsSaving(true);
    try {
      const updated = await api.updateDownstreamPricing({ clear_admin_token: true });
      setDsAdminToken("");
      // 仅更新状态摘要，保留管理员尚未保存的表单修改。
      setDownstream(updated);
      toast.success("已清除保存的下游管理员令牌");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "清除令牌失败");
    } finally {
      setDsSaving(false);
    }
  };

  const refreshDownstreamNow = async () => {
    setDsRefreshing(true);
    try {
      const updated = await api.refreshDownstreamPricing();
      // 仅更新同步快照摘要，避免覆盖管理员尚未保存的表单编辑。
      setDownstream(updated);
      refreshSoon();
      toast.success(`已刷新下游 Sub2API 分组定价（${updated.groups.length} 个分组）`);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "刷新下游定价失败");
    } finally {
      setDsRefreshing(false);
    }
  };

  useEffect(() => {
    void loadSites();
    void loadSub2Sites();
    // 只在进入设置页时拉一次。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const saveSite = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (siteSaving) return;
    setSiteSaving(true);
    try {
      await api.saveNewApiSite(
        siteBaseUrl.trim(),
        siteUserId.trim(),
        siteToken.trim() || undefined,
      );
      setSiteToken("");
      await loadSites();
      toast.success("已保存站点凭据，管理地址匹配的账号可自动使用");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存站点凭据失败");
    } finally {
      setSiteSaving(false);
    }
  };

  const removeSite = async (baseUrl: string) => {
    setDeletingSite(baseUrl);
    try {
      await api.deleteNewApiSite(baseUrl);
      await loadSites();
      toast.success("站点凭据已删除");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "删除站点凭据失败");
    } finally {
      setDeletingSite(null);
    }
  };

  const parseSub2AliasUrls = (raw: string): string[] =>
    raw
      .split(/[\s,;，；]+/)
      .map((item) => item.trim())
      .filter(Boolean);

  const normalizedSub2InputKey = sub2BaseUrl.trim().replace(/\/+$/, "");
  const editingExistingSub2Site =
    normalizedSub2InputKey !== "" &&
    sub2Sites.some((site) => site.base_url === normalizedSub2InputKey);

  const saveSub2Site = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (sub2Saving || testingSub2Site !== null) return;
    const submittedUrl = sub2BaseUrl;
    const submittedRt = sub2RefreshToken;
    const submittedAt = sub2AccessToken;
    const submittedAliases = parseSub2AliasUrls(sub2AliasUrls);
    // 仅当管理员主动编辑过别名输入框时才提交 alias_urls，避免未编辑的空表单覆盖自动发现或已保存别名。
    if (!submittedRt.trim() && !sub2AliasUrlsDirty) return;
    const aliasesToSend = sub2AliasUrlsDirty ? submittedAliases : undefined;
    setSub2Saving(true);
    try {
      const saved = await api.saveSub2ApiSite(
        submittedUrl.trim(),
        submittedRt.trim() || undefined,
        submittedAt.trim() || undefined,
        aliasesToSend,
      );
      setSub2BaseUrl(saved.base_url);
      setSub2AliasUrls((saved.alias_urls ?? []).join("\n"));
      setSub2RefreshToken((cur) => (cur === submittedRt ? "" : cur));
      setSub2AccessToken((cur) => (cur === submittedAt ? "" : cur));
      setSub2AliasUrlsDirty(false);
      sub2FormRef.current = {
        baseUrl: saved.base_url,
        aliasDirty: false,
        editSeq: sub2FormRef.current.editSeq,
      };
      await loadSub2Sites();
      toast.success(
        submittedRt.trim()
          ? "已保存 Sub2API 站点会话凭据并触发关联启用账号同步，可点击「测试连接」验证拉取并自动发现关联推理域名"
          : "已更新 Sub2API 站点关联推理域名并触发关联启用账号同步",
      );
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "保存 Sub2API 站点会话失败");
    } finally {
      setSub2Saving(false);
    }
  };

  const testSub2Site = async (baseUrl: string) => {
    if (sub2Saving || testingSub2Site !== null) return;
    setTestingSub2Site(baseUrl);
    const startSeq = sub2FormRef.current.editSeq;
    try {
      const result = await api.testSub2ApiSite(baseUrl);
      await loadSub2Sites();
      const formNow = sub2FormRef.current;
      if (
        formNow.editSeq === startSeq &&
        !formNow.aliasDirty &&
        formNow.baseUrl === result.site.base_url
      ) {
        setSub2AliasUrls((result.site.alias_urls ?? []).join("\n"));
      }
      const syncHint =
        result.triggered_accounts && result.triggered_accounts > 0
          ? `；已触发 ${result.triggered_accounts} 个关联启用账号自动同步价格`
          : "";
      if (result.source === "usage_fallback") {
        toast.success(
          result.models > 0
            ? `连接正常（站方未开启模型广场，已通过账单流水反推）：识别到 ${result.models} 个模型单价${syncHint}`
            : `连接正常（站方未开启模型广场；当前账单暂无可用 Token 流水，产生调用后将自动反推单价）${syncHint}`,
        );
      } else {
        toast.success(
          `连接正常：读取到 ${result.groups} 个分组、${result.models} 个模型（含 ${result.per_call_models} 个按次模型）${syncHint}`,
        );
      }
    } catch (cause) {
      await loadSub2Sites();
      toast.error(cause instanceof Error ? cause.message : "测试 Sub2API 站点会话失败");
    } finally {
      setTestingSub2Site(null);
    }
  };

  const removeSub2Site = async (baseUrl: string) => {
    setDeletingSub2Site(baseUrl);
    try {
      await api.deleteSub2ApiSite(baseUrl);
      await loadSub2Sites();
      toast.success("Sub2API 站点会话凭据已删除");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "删除 Sub2API 站点会话失败");
    } finally {
      setDeletingSub2Site(null);
    }
  };

  const [exportPassword, setExportPassword] = useState("");
  const [exporting, setExporting] = useState(false);
  const [importPassword, setImportPassword] = useState("");
  const [importFile, setImportFile] = useState<File | null>(null);
  const [importing, setImporting] = useState(false);
  const [confirmImport, setConfirmImport] = useState(false);
  const fileInput = useRef<HTMLInputElement>(null);

  const downloadBackup = async () => {
    if (!exportPassword) return;
    setExporting(true);
    try {
      const content = await api.exportBackup(exportPassword);
      const blob = new Blob([content], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = `akhub-backup-${new Date().toISOString().slice(0, 10)}.json`;
      anchor.click();
      URL.revokeObjectURL(url);
      setExportPassword("");
      toast.success("备份已导出，请妥善保管备份口令");
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "导出失败");
    } finally {
      setExporting(false);
    }
  };

  const restoreBackup = async () => {
    if (!importFile || !importPassword) return;
    setImporting(true);
    try {
      const content = await importFile.text();
      const result = await api.importBackup(importPassword, content);
      toast.success(
        `已恢复 ${result.groups} 个分组、${result.accounts} 个账号、${result.logical_models} 个下游模型`,
      );
      setImportPassword("");
      setImportFile(null);
      if (fileInput.current) fileInput.current.value = "";
      void loadSites();
      void loadSub2Sites();
      refreshSoon();
      setConfirmImport(false);
    } catch (cause) {
      toast.error(cause instanceof Error ? cause.message : "恢复失败");
      setConfirmImport(false);
    } finally {
      setImporting(false);
    }
  };

  return (
    <div className="stack" style={{ gap: 16 }}>
      <div className="row settings-tab-bar" style={{ justifyContent: "space-between" }}>
        <Segmented
          value={tab}
          options={SETTINGS_TABS}
          onChange={setTab}
          label="设置分区"
        />
        {hasSettingsChanges && tab !== "runtime" && (
          <Button size="sm" variant="secondary" onClick={() => setTab("runtime")}>
            运行参数有未保存更改
          </Button>
        )}
      </div>

      {pendingRestart.length > 0 && (
        <div className="callout callout-warn" role="status">
          <span style={{ flex: 1 }}>
            以下修改需要重启 Akhub 才会生效：{pendingRestart.join("、")}。
          </span>
        </div>
      )}

      {tab === "runtime" && (
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">运行参数</h2>
          <span className="section-desc">大多数字段保存后即时热生效，标记「需重启」的字段下次重启后生效</span>
          <div className="section-actions">
            {hasSettingsChanges && <span className="dirty-badge">未保存</span>}
            <Button
              size="sm"
              variant="ghost"
              type="button"
              onClick={resetSettings}
              disabled={!hasSettingsChanges || settingsSaving}
            >
              重置更改
            </Button>
            <Button
              type="submit"
              form="settings-form"
              variant="primary"
              size="sm"
              disabled={settingsSaving || settingsInvalid || !hasSettingsChanges}
            >
              {settingsSaving && <span className="spinner spinner-sm" aria-hidden="true" />}
              {settingsSaving ? "保存中…" : "保存"}
            </Button>
          </div>
        </header>
        <form id="settings-form" className="form-grid" onSubmit={saveSettings}>
          <div className="settings-grid">
            {SETTING_FIELDS.map((field) => {
              const limit = settings.limits[field.key];
              const current = parseSettingNumber(settingsForm[field.key]);
              const serverValue =
                field.key === "client_gone_drain_secs"
                  ? (settings.client_gone_drain_secs ?? 60)
                  : settings[field.key];
              const changed = current !== null && current !== serverValue;
              return (
                <Field
                  key={field.key}
                  label={field.label}
                  error={settingValidation[field.key]}
                  hint={
                    <span>
                      {limit
                        ? `范围：${formatSettingValue(field.key, limit.min)} 至 ${formatSettingValue(field.key, limit.max)}`
                        : `单位：${field.unit}`}
                      {current !== null && <> · 当前填写约 {humanizeSetting(field.key, current)}</>}
                      {field.hint ? ` · ${field.hint}` : ""}
                      {field.hint === "需重启生效" && (
                        <InfoTip label="为什么需要重启">
                          关闭服务时等待在途请求完成的时间只能在启动时读取，因此修改后需要重启 Akhub。
                        </InfoTip>
                      )}
                    </span>
                  }
                >
                  {(id) => (
                    <div className="stack" style={{ gap: 6 }}>
                      <div className="input-with-unit">
                        <input
                          id={id}
                          className="input mono"
                          type="number"
                          inputMode="numeric"
                          min={limit?.min}
                          max={limit?.max}
                          step={1}
                          value={settingsForm[field.key]}
                          onChange={(event) =>
                            setSettingsForm((current) => ({
                              ...current,
                              [field.key]: event.target.value,
                            }))
                          }
                        />
                        <span className="input-unit">{field.unit}</span>
                      </div>
                      <div className="preset-row">
                        {field.presets.map((preset) => (
                          <button
                            key={preset}
                            type="button"
                            className={`preset-chip${String(preset) === settingsForm[field.key] ? " is-active" : ""}`}
                            onClick={() =>
                              setSettingsForm((current) => ({
                                ...current,
                                [field.key]: String(preset),
                              }))
                            }
                          >
                            {humanizeSetting(field.key, preset)}
                          </button>
                        ))}
                        {changed && <span className="dirty-badge">已改</span>}
                      </div>
                    </div>
                  )}
                </Field>
              );
            })}
          </div>
          {(parseSettingNumber(settingsForm.retention_days) === 0 ||
            parseSettingNumber(settingsForm.response_state_days) === 0) && (
            <div className="callout callout-warn" role="status">
              <span>保留天数填 0 会停止写入对应历史数据，且不可逆；保存前会再确认一次。</span>
            </div>
          )}
          <p className="settings-note">
            请求体上限按 bytes 保存；只有发生变化的字段会提交。
          </p>
        </form>
      </section>
      )}

      {tab === "downstream" && (
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">下游 Sub2API 定价门控</h2>
          <span className="section-desc">
            定时读取下游分组倍率与模型价格；高于下游售价的上游目标会在调度热路径自动停调（实时防倒挂）。
          </span>
        </header>
        <div className="section-body">
          <div className="row" style={{ gap: 8, flexWrap: "wrap", marginBottom: 12 }}>
            {!dsLoaded ? (
              <Badge tone={dsLoadError ? "danger" : "neutral"} dot>
                {dsLoadError ? "读取失败" : "读取配置中…"}
              </Badge>
            ) : (
              <Badge tone={downstream?.enabled ? "success" : "neutral"} dot>
                {downstream?.enabled ? "已启用" : "未启用"}
              </Badge>
            )}
            {dsLoadError && (
              <Button type="button" size="sm" variant="secondary" onClick={() => void loadDownstream()}>
                重试读取
              </Button>
            )}
            {downstream?.stale && (
              <Badge tone="warn" dot>
                快照已过期（沿用上次有效值）
              </Badge>
            )}
            <Badge tone="info">
              已同步 {downstream?.groups.length ?? 0} 个下游分组
            </Badge>
            {downstream?.refreshed_at && (
              <span className="text-faint" style={{ fontSize: 12 }}>
                上次同步：{new Date(downstream.refreshed_at * 1000).toLocaleString()}
              </span>
            )}
            {downstream?.has_admin_token && (
              <Badge tone="neutral">已保存管理员令牌（覆盖专属分组）</Badge>
            )}
          </div>
          {downstream?.last_error && (
            <p className="field-error" style={{ marginBottom: 12 }}>
              最近错误：{downstream.last_error}
            </p>
          )}

          <form className="form-grid" onSubmit={saveDownstream}>
            <div className="form-row-2">
              <Field label="启用门控" hint="关闭时仅按各分组手动倍率上限拦截。">
                {(id) => (
                  <select
                    id={id}
                    className="select"
                    value={dsEnabled ? "on" : "off"}
                    onChange={(e) => setDsEnabled(e.target.value === "on")}
                  >
                    <option value="off">关闭（默认）</option>
                    <option value="on">启用（按 Sub2API 售价实时停调超价渠道）</option>
                  </select>
                )}
              </Field>
              <Field
                label="允许内网地址"
                hint="下游 Sub2API 部署在同机/私网时开启，否则按 SSRF 策略拦截。"
              >
                {(id) => (
                  <select
                    id={id}
                    className="select"
                    value={dsAllowPrivate ? "on" : "off"}
                    onChange={(e) => setDsAllowPrivate(e.target.value === "on")}
                  >
                    <option value="off">禁止（默认）</option>
                    <option value="on">允许</option>
                  </select>
                )}
              </Field>
            </div>

            <Field
              label="Sub2API 地址"
              error={dsUrlErr ?? undefined}
              hint="填写下游站根地址（例如 https://your-sub2api.example.com），不要带 /api/v1。"
            >
              {(id) => (
                <input
                  id={id}
                  className="input mono"
                  value={dsBaseUrl}
                  onChange={(e) => setDsBaseUrl(e.target.value)}
                  placeholder="https://your-sub2api.example.com"
                />
              )}
            </Field>

            <div className="form-row-2">
              <Field
                label="刷新间隔（秒）"
                error={dsRefreshErr ?? undefined}
                hint="范围 30–3600 秒。"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="number"
                    min={30}
                    max={3600}
                    value={dsRefreshSecs}
                    onChange={(e) => setDsRefreshSecs(e.target.value)}
                  />
                )}
              </Field>
              <Field
                label="过期告警阈值（秒）"
                error={dsStaleErr ?? undefined}
                hint="超时仅告警并保留上次快照，不会因下游短暂重启中断全部请求。"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="number"
                    min={60}
                    max={86400}
                    value={dsMaxStaleSecs}
                    onChange={(e) => setDsMaxStaleSecs(e.target.value)}
                  />
                )}
              </Field>
            </div>

            <div className="form-row-2">
              <Field
                label="CNY / USD 汇率"
                error={dsRateErr ?? undefined}
                hint="仅用于按 Token 计价的人民币模型折算为 USD；中转站按次 / 图片 / 视频口径按 1 CNY = 1 USD 直接对比。"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    value={dsCnyPerUsd}
                    onChange={(e) => setDsCnyPerUsd(e.target.value)}
                    placeholder="7.2"
                  />
                )}
              </Field>
              <Field
                label="高峰时段时区偏移（小时）"
                error={dsOffsetErr ?? undefined}
                hint="UTC 偏移小时数；东八区填 8（与 Sub2API 默认时区一致）。"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="number"
                    min={-12}
                    max={14}
                    value={dsPeakOffset}
                    onChange={(e) => setDsPeakOffset(e.target.value)}
                  />
                )}
              </Field>
            </div>

            <div className="form-row-2">
              <Field
                label="缺失上游或下游单价时严格停调"
                hint="默认开启：当 Token、按次/生图或视频模型缺少上游基础单价（如受保护 Sub2API 站点未配会话）或下游未定价时拒绝放行，避免盲打亏本；可在模型管理中手动补填价格或配置站点会话后自动放行。"
              >
                {(id) => (
                  <select
                    id={id}
                    className="select"
                    value={dsFailClosedMissing ? "on" : "off"}
                    onChange={(e) => setDsFailClosedMissing(e.target.value === "on")}
                  >
                    <option value="on">开启（默认，严格防倒挂）</option>
                    <option value="off">关闭（缺价时允许放行）</option>
                  </select>
                )}
              </Field>
              <Field
                label="下游快照过期或未就绪时严格拦截"
                hint="开启后，启用门控但快照未同步或超过过期阈值时拒绝放行，避免价格漂移（推荐开启）。"
              >
                {(id) => (
                  <select
                    id={id}
                    className="select"
                    value={dsFailClosedStale ? "on" : "off"}
                    onChange={(e) => setDsFailClosedStale(e.target.value === "on")}
                  >
                    <option value="on">开启（默认，快照异常时止损）</option>
                    <option value="off">关闭（允许沿用旧快照或放行）</option>
                  </select>
                )}
              </Field>
            </div>

            <Field
              label="管理员令牌（可选）"
              hint="留空走公开 /api/v1/model-plaza；填入管理员 API Key 或 JWT 后走 /api/v1/admin/model-plaza（覆盖专属分组），使用主密钥密封落库且不进备份。"
            >
              {(id) => (
                <div className="row" style={{ gap: 8 }}>
                  <input
                    id={id}
                    className="input mono"
                    type="password"
                    autoComplete="off"
                    value={dsAdminToken}
                    onChange={(e) => setDsAdminToken(e.target.value)}
                    placeholder={downstream?.has_admin_token ? "已保存，留空保持不变" : "可选：x-api-key 或 JWT"}
                  />
                  {downstream?.has_admin_token && (
                    <Button
                      type="button"
                      size="sm"
                      variant="ghost"
                      disabled={dsSaving}
                      onClick={clearDownstreamToken}
                    >
                      清空令牌
                    </Button>
                  )}
                </div>
              )}
            </Field>

            <div className="row" style={{ gap: 8, justifyContent: "flex-end" }}>
              <Button
                type="button"
                variant="secondary"
                disabled={
                  dsRefreshing ||
                  !downstream?.base_url ||
                  dsBaseUrl.trim() !== downstream.base_url
                }
                title={
                  !downstream?.base_url || dsBaseUrl.trim() !== downstream.base_url
                    ? "请先保存 Sub2API 地址后再刷新下游价格快照"
                    : !downstream?.enabled
                      ? "未启用门控时也会拉取预览快照并计算下方影响预览，不会拦截线上流量"
                      : "立即从下游 Sub2API 拉取最新分组定价"
                }
                onClick={refreshDownstreamNow}
              >
                {dsRefreshing ? "刷新中…" : "立即刷新下游价格"}
              </Button>
              <Button type="submit" variant="primary" disabled={!dsLoaded || dsSaving || dsInvalid}>
                {dsSaving ? "保存中…" : "保存"}
              </Button>
            </div>
          </form>

          <div className="table-wrap" style={{ marginTop: 16 }}>
            <table className="data">
              <thead>
                <tr>
                  <th>分组 ID</th>
                  <th>分组名</th>
                  <th>平台</th>
                  <th>基础倍率</th>
                  <th>当前生效倍率</th>
                  <th>图片独立倍率</th>
                  <th>模型数</th>
                </tr>
              </thead>
              <tbody>
                {!downstream || downstream.groups.length === 0 ? (
                  <tr>
                    <td colSpan={7} className="text-faint">
                      暂无已同步的下游分组快照。填写地址并保存后点击「立即刷新下游价格」即可预览（未启用时不影响线上流量）。
                    </td>
                  </tr>
                ) : (
                  downstream.groups.map((g) => (
                    <tr key={`${g.id}-${g.name}`}>
                      <td className="mono">{g.id}</td>
                      <td className="cell-strong">{g.name}</td>
                      <td className="cell-dim">{g.platform || "—"}</td>
                      <td className="mono">{g.rate_multiplier}</td>
                      <td className="mono">{g.effective_rate_multiplier}</td>
                      <td className="mono">
                        {g.image_rate_independent && g.image_rate_multiplier
                          ? g.image_rate_multiplier
                          : "—"}
                      </td>
                      <td className="mono">{g.models}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>

          <div style={{ marginTop: 20 }}>
            <div className="row" style={{ gap: 8, marginBottom: 8, alignItems: "center" }}>
              <h3 className="section-title" style={{ fontSize: 14, margin: 0 }}>
                影响预览 / 待补齐价格账号
              </h3>
              <Badge tone={(downstream?.preview_blocked.length ?? 0) > 0 ? "warn" : "success"}>
                {(downstream?.preview_blocked.length ?? 0) > 0
                  ? `${downstream?.preview_blocked.length} 条命中`
                  : "暂无命中"}
              </Badge>
              {!downstream?.enabled && (downstream?.groups.length ?? 0) > 0 && (
                <span className="text-faint" style={{ fontSize: 12 }}>
                  当前门控未启用：以下为模拟开启后的拦截影响预览
                </span>
              )}
            </div>
            <div className="table-wrap">
              <table className="data">
                <thead>
                  <tr>
                    <th>分组</th>
                    <th>模型</th>
                    <th>账号 / 上游模型</th>
                    <th>原因类型</th>
                    <th>说明</th>
                    <th>状态</th>
                  </tr>
                </thead>
                <tbody>
                  {!downstream || downstream.preview_blocked.length === 0 ? (
                    <tr>
                      <td colSpan={6} className="text-faint">
                        {downstream && downstream.groups.length > 0
                          ? "按当前快照与严格开关评估，没有会被拦截的目标。"
                          : "请先同步一次下游定价快照以查看影响预览。"}
                      </td>
                    </tr>
                  ) : (
                    downstream.preview_blocked.map((item: DownstreamPreviewBlock, idx: number) => {
                      const badgeMeta: {
                        label: string;
                        tone: "danger" | "warn" | "info" | "neutral";
                      } =
                        item.kind === "binding_unmatched"
                          ? { label: "绑定未命中", tone: "danger" }
                          : item.kind === "snapshot_stale"
                            ? { label: "快照过期", tone: "danger" }
                            : item.kind === "missing_price"
                              ? { label: "缺失上游价", tone: "warn" }
                              : { label: "超价倒挂", tone: "warn" };
                      return (
                        <tr
                          key={`${item.group_id}-${item.logical_model}-${item.account_id}-${item.upstream_model}-${idx}`}
                        >
                          <td>{item.group_name}</td>
                          <td className="mono">{item.logical_model}</td>
                          <td>
                            <div className="stack" style={{ gap: 2 }}>
                              {navigate ? (
                                <button
                                  type="button"
                                  className="link-button"
                                  style={{ textAlign: "left" }}
                                  onClick={() =>
                                    navigate("accounts", {
                                      account: item.account_id,
                                      manage: "1",
                                    })
                                  }
                                >
                                  {item.account_name}
                                </button>
                              ) : (
                                <span>{item.account_name}</span>
                              )}
                              <span className="mono text-faint" style={{ fontSize: 11 }}>
                                {item.upstream_model}
                              </span>
                            </div>
                          </td>
                          <td>
                            <Badge tone={badgeMeta.tone}>{badgeMeta.label}</Badge>
                          </td>
                          <td style={{ fontSize: 12 }}>{item.reason}</td>
                          <td>
                            <Badge tone={item.would_block_now ? "danger" : "warn"}>
                              {item.would_block_now ? "立即拦截" : "开启后拦截"}
                            </Badge>
                          </td>
                        </tr>
                      );
                    })
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </section>
      )}

      {tab === "sites" && (
      <>
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">New API 站点凭据</h2>
          <span className="section-desc">
            按管理地址共享，账号自填的令牌优先。账号未填管理地址时按 API 地址匹配。
          </span>
        </header>
        <div className="section-body">
          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr>
                  <th>管理地址</th>
                  <th>用户 ID</th>
                  <th style={{ width: 150 }} />
                </tr>
              </thead>
              <tbody>
                {sites.length === 0 ? (
                  <tr>
                    <td colSpan={3} className="text-faint">
                      还没有站点级凭据；下面的表单保存后即时生效。
                    </td>
                  </tr>
                ) : (
                  sites.map((site) => (
                    <tr key={site.base_url}>
                      <td className="mono cell-strong">{site.base_url}</td>
                      <td className="mono">{site.user_id}</td>
                      <td>
                        <div className="row" style={{ gap: 6, justifyContent: "flex-end" }}>
                          <Button
                            variant="ghost"
                            size="sm"
                            onClick={() => {
                              setSiteBaseUrl(site.base_url);
                              setSiteUserId(site.user_id);
                              setSiteToken("");
                            }}
                          >
                            编辑
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            disabled={deletingSite === site.base_url}
                            onClick={() => setConfirmSite(site)}
                          >
                            {deletingSite === site.base_url ? "删除中…" : "删除"}
                          </Button>
                        </div>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
          <form className="form-grid" style={{ marginTop: 12 }} onSubmit={saveSite}>
            <div className="form-row-2">
              <Field label="管理地址" hint="填写上游管理站点的地址">
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    value={siteBaseUrl}
                    onChange={(event) => setSiteBaseUrl(event.target.value)}
                    placeholder="https://..."
                  />
                )}
              </Field>
              <Field label="用户 ID" hint="New API 个人设置页显示的用户 ID">
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    value={siteUserId}
                    onChange={(event) => setSiteUserId(event.target.value)}
                    placeholder="1"
                  />
                )}
              </Field>
            </div>
            <Field
              label="访问令牌"
              hint="New API 个人设置页生成，不是登录密码；留空表示沿用已保存的令牌。"
            >
              {(id) => (
                <input
                  id={id}
                  className="input mono"
                  type="password"
                  value={siteToken}
                  autoComplete="off"
                  onChange={(event) => setSiteToken(event.target.value)}
                  placeholder="留空则保持不变"
                />
              )}
            </Field>
            <div className="row" style={{ justifyContent: "flex-end" }}>
              <Button
                type="submit"
                variant="primary"
                disabled={siteSaving || !siteBaseUrl.trim() || !siteUserId.trim()}
              >
                {siteSaving && <span className="spinner" aria-hidden="true" />}
                {siteSaving ? "保存中…" : "保存站点凭据"}
              </Button>
            </div>
          </form>
        </div>
      </section>

      <section className="section">
        <header className="section-head">
          <h2 className="section-title">Sub2API 站点会话凭据</h2>
          <span className="section-desc">
            供开启「登录后才可查看模型广场」或关闭模型广场（自动回退账单流水反推）的 Sub2API 上游自动同步按次/Token 单价，并通过{" "}
            <code>/api/v1/auth/refresh</code> 自动续期。
          </span>
        </header>
        <div className="section-body stack" style={{ gap: 14 }}>
          <div className="callout">
            <span>
              获取方式：在浏览器<b>无痕窗口</b>登录上游 Sub2API → 打开开发者工具（F12）→ Application /
              Local Storage → 复制 <code>refresh_token</code> 粘贴到下方，保存后<b>直接关闭无痕窗口（不要点退出登录）</b>，避免与日常浏览器互相轮换顶失效。新版站点若支持个人静态密钥{" "}
              <code>uak_...</code> 也可直接填入；若站方面板域名与 API 推理域名不同，点击「测试连接」会自动发现站方公开的关联域名。
            </span>
          </div>

          <div className="table-wrap">
            <table className="data">
              <thead>
                <tr>
                  <th>管理地址</th>
                  <th>状态</th>
                  <th>访问令牌到期</th>
                  <th>上次续期</th>
                  <th style={{ width: 220 }} />
                </tr>
              </thead>
              <tbody>
                {sub2Sites.length === 0 ? (
                  <tr>
                    <td colSpan={5} className="text-faint">
                      还没有配置 Sub2API 站点会话；公开模型广场无需配置，仅在上游强制登录或关闭模型广场时使用。
                    </td>
                  </tr>
                ) : (
                  sub2Sites.map((site) => {
                    const fmtTs = (ts: number | null) =>
                      ts ? new Date(ts * 1000).toLocaleString() : "—";
                    return (
                      <tr key={site.base_url}>
                        <td className="mono cell-strong">
                          <div>{site.base_url}</div>
                          {site.alias_urls && site.alias_urls.length > 0 && (
                            <div
                              className="text-faint"
                              style={{ fontSize: 12, fontWeight: 400, marginTop: 2 }}
                            >
                              关联域名：{site.alias_urls.join("、")}
                            </div>
                          )}
                        </td>
                        <td>
                          {site.last_error ? (
                            <div className="stack" style={{ gap: 4 }}>
                              <Badge tone="danger">续期/拉取失败</Badge>
                              <span className="text-faint" style={{ fontSize: 12 }}>
                                {site.last_error}
                              </span>
                            </div>
                          ) : site.has_access_token || site.last_refreshed_at !== null ? (
                            <Badge tone="success">已就绪</Badge>
                          ) : (
                            <Badge tone="neutral">待首次验证</Badge>
                          )}
                        </td>
                        <td className="mono cell-dim">{fmtTs(site.access_expires_at)}</td>
                        <td className="mono cell-dim">{fmtTs(site.last_refreshed_at)}</td>
                        <td>
                          <div className="row" style={{ gap: 6, justifyContent: "flex-end" }}>
                            <Button
                              variant="secondary"
                              size="sm"
                              disabled={testingSub2Site !== null || sub2Saving}
                              onClick={() => void testSub2Site(site.base_url)}
                            >
                              {testingSub2Site === site.base_url ? "测试中…" : "测试连接"}
                            </Button>
                            <Button
                              variant="ghost"
                              size="sm"
                              disabled={sub2Saving}
                              onClick={() => {
                                setSub2BaseUrl(site.base_url);
                                setSub2RefreshToken("");
                                setSub2AccessToken("");
                                setSub2AliasUrls((site.alias_urls ?? []).join("\n"));
                                setSub2AliasUrlsDirty(false);
                                sub2FormRef.current = {
                                  baseUrl: site.base_url,
                                  aliasDirty: false,
                                  editSeq: sub2FormRef.current.editSeq + 1,
                                };
                              }}
                            >
                              更新
                            </Button>
                            <Button
                              variant="ghost"
                              size="sm"
                              disabled={deletingSub2Site === site.base_url}
                              onClick={() => setConfirmSub2Site(site)}
                            >
                              {deletingSub2Site === site.base_url ? "删除中…" : "删除"}
                            </Button>
                          </div>
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>

          <form className="form-grid" onSubmit={saveSub2Site}>
            <div className="form-row-2">
              <Field label="管理地址" hint="填写上游 Sub2API 面板地址（自动剥离末尾 /v1）">
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    disabled={sub2Saving}
                    value={sub2BaseUrl}
                    onChange={(event) => {
                      const next = event.target.value;
                      setSub2BaseUrl(next);
                      sub2FormRef.current = {
                        baseUrl: next.trim().replace(/\/+$/, ""),
                        aliasDirty: sub2FormRef.current.aliasDirty,
                        editSeq: sub2FormRef.current.editSeq + 1,
                      };
                    }}
                    placeholder="https://sub2api.example.com"
                  />
                )}
              </Field>
              <Field
                label="Refresh Token（或 uak_ 密钥）"
                hint={
                  editingExistingSub2Site
                    ? "留空则仅更新关联推理域名，保持现有令牌不变；填写新值将覆盖并重新验证。"
                    : "经主密钥加密保存；续期后新令牌自动轮换写回，不会明文回显。"
                }
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="password"
                    autoComplete="off"
                    disabled={sub2Saving}
                    value={sub2RefreshToken}
                    onChange={(event) => setSub2RefreshToken(event.target.value)}
                    placeholder={
                      editingExistingSub2Site
                        ? "留空保持现有令牌不变"
                        : "粘贴 localStorage 中的 refresh_token"
                    }
                  />
                )}
              </Field>
            </div>
            <div className="form-row-2">
              <Field
                label="当前 Access Token（可选）"
                hint="可选：同时粘贴 auth_token（JWT），在到期前可直接复用；留空则在首次拉取时自动通过 refresh_token 换取。"
              >
                {(id) => (
                  <input
                    id={id}
                    className="input mono"
                    type="password"
                    autoComplete="off"
                    disabled={sub2Saving}
                    value={sub2AccessToken}
                    onChange={(event) => setSub2AccessToken(event.target.value)}
                    placeholder="可选：留空即自动刷新获取"
                  />
                )}
              </Field>
              <Field
                label="关联推理域名（可选）"
                hint="面板域名与 API 推理域名不同（跨主域）时可填多个，逗号或换行分隔；点击「测试连接」也会自动发现。"
              >
                {(id) => (
                  <textarea
                    id={id}
                    className="input mono"
                    rows={2}
                    disabled={sub2Saving}
                    value={sub2AliasUrls}
                    onChange={(event) => {
                      setSub2AliasUrls(event.target.value);
                      setSub2AliasUrlsDirty(true);
                      sub2FormRef.current = {
                        ...sub2FormRef.current,
                        aliasDirty: true,
                        editSeq: sub2FormRef.current.editSeq + 1,
                      };
                    }}
                    placeholder="例如：https://api-proxy.example.net"
                  />
                )}
              </Field>
            </div>
            <div className="row" style={{ justifyContent: "flex-end" }}>
              <Button
                type="submit"
                variant="primary"
                disabled={
                  sub2Saving ||
                  testingSub2Site !== null ||
                  !sub2BaseUrl.trim() ||
                  (!sub2RefreshToken.trim() && !(editingExistingSub2Site && sub2AliasUrlsDirty))
                }
              >
                {sub2Saving && <span className="spinner" aria-hidden="true" />}
                {sub2Saving ? "保存中…" : "保存 Sub2API 会话"}
              </Button>
            </div>
          </form>
        </div>
      </section>
      </>
      )}

      {tab === "storage" && (
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">SQLite 存储诊断与维护</h2>
          <span className="section-desc">读写分离连接池 · 透明 Gzip 状态压缩 · 在线安全维护</span>
          <div className="section-actions">
            <Button
              size="sm"
              variant="secondary"
              disabled={storageLoading}
              onClick={() => void loadStorage()}
            >
              {storageLoading ? "读取中…" : "刷新统计"}
            </Button>
          </div>
        </header>
        <div className="section-body stack" style={{ gap: 16 }}>
          {storageLoading && !storageInfo ? (
            <Skeleton rows={3} />
          ) : storageInfo ? (
            <>
              {storageInfo.storage.auto_vacuum_mode === "none" &&
                storageInfo.storage.freelist_pages > 500 && (
                  <div className="callout callout-warn">
                    <span>
                      当前历史库为 <code>auto_vacuum = NONE</code>，已存在{" "}
                      <b>{storageInfo.storage.freelist_pages.toLocaleString()}</b> 个未回收空闲页（约{" "}
                      {formatBytes(storageInfo.storage.freelist_bytes)}）。增量回收对 NONE 模式无效，
                      如需彻底瘦身请在低峰期离线执行一次 <code>PRAGMA auto_vacuum=INCREMENTAL; VACUUM;</code>。
                    </span>
                  </div>
                )}
              <div className="metrics">
                <div className="metric">
                  <div className="metric-label">主库 / WAL 体积</div>
                  <div className="metric-value mono">
                    {formatBytes(storageInfo.storage.db_bytes)}
                  </div>
                  <div className="metric-hint">
                    WAL {formatBytes(storageInfo.storage.wal_bytes)} · {storageInfo.storage.journal_mode.toUpperCase()}
                  </div>
                </div>
                <div className="metric">
                  <div className="metric-label">空闲页 / 回收模式</div>
                  <div className="metric-value mono">
                    {formatBytes(storageInfo.storage.freelist_bytes)}
                  </div>
                  <div className="metric-hint">
                    {storageInfo.storage.freelist_pages.toLocaleString()} 页 ·{" "}
                    <Badge
                      tone={storageInfo.storage.auto_vacuum_mode === "incremental" ? "success" : "warn"}
                    >
                      {storageInfo.storage.auto_vacuum_mode}
                    </Badge>
                  </div>
                </div>
                <div className="metric">
                  <div className="metric-label">请求 / 尝试记录</div>
                  <div className="metric-value mono">
                    {storageInfo.storage.request_records_count.toLocaleString()}
                  </div>
                  <div className="metric-hint">
                    尝试明细 {storageInfo.storage.request_attempts_count.toLocaleString()} 行
                  </div>
                </div>
                <div className="metric">
                  <div className="metric-label">状态链 / 粘性绑定</div>
                  <div className="metric-value mono">
                    {storageInfo.storage.response_states_count.toLocaleString()}
                  </div>
                  <div className="metric-hint">
                    粘性 {storageInfo.sticky_bindings} 条 · 审计 {storageInfo.storage.audit_log_count.toLocaleString()} 行
                  </div>
                </div>
              </div>
              <div className="row" style={{ gap: 8, flexWrap: "wrap" }}>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={maintBusy !== null}
                  onClick={() => void runMaintenance("checkpoint")}
                >
                  {maintBusy === "checkpoint" ? "执行中…" : "执行 WAL Checkpoint (TRUNCATE)"}
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={maintBusy !== null}
                  onClick={() => void runMaintenance("incremental_vacuum")}
                >
                  {maintBusy === "incremental_vacuum" ? "回收中…" : "增量回收空闲页"}
                </Button>
                <Button
                  size="sm"
                  variant="secondary"
                  disabled={maintBusy !== null}
                  onClick={() => void runMaintenance("optimize")}
                >
                  {maintBusy === "optimize" ? "优化中…" : "刷新规划器统计 (PRAGMA optimize)"}
                </Button>
                <Button
                  size="sm"
                  variant="ghost"
                  disabled={maintBusy !== null || storageInfo.sticky_bindings === 0}
                  onClick={() => void clearAllSticky()}
                >
                  {maintBusy === "sticky" ? "清空中…" : `清空全部粘性会话 (${storageInfo.sticky_bindings})`}
                </Button>
              </div>
            </>
          ) : (
            <div className="table-empty">未能加载存储统计</div>
          )}
        </div>
      </section>
      )}

      {tab === "security" && (
      <>
      <section className="section">
        <header className="section-head">
          <h2 className="section-title">管理员账号</h2>
          <span className="section-desc">用户名创建后不可修改</span>
        </header>
        <form className="form-grid" onSubmit={changePassword}>
          <div className="form-row-2">
            <Field label="用户名" hint="当前登录账号（创建后不可修改）">
              {(id) => (
                <input
                  id={id}
                  className="input mono"
                  value={adminUsername}
                  readOnly
                  aria-readonly="true"
                />
              )}
            </Field>
            <Field label="当前密码">
              {(id) => (
                <div className="input-affix">
                  <input
                    id={id}
                    className="input"
                    type={showCurrentPassword ? "text" : "password"}
                    value={currentPassword}
                    autoComplete="current-password"
                    onChange={(event) => setCurrentPassword(event.target.value)}
                  />
                  <button
                    type="button"
                    className="input-affix-button"
                    aria-label={showCurrentPassword ? "隐藏当前密码" : "显示当前密码"}
                    onClick={() => setShowCurrentPassword((current) => !current)}
                  >
                    {showCurrentPassword ? "隐藏" : "显示"}
                  </button>
                </div>
              )}
            </Field>
          </div>
          <div className="form-row-2">
            <Field
              label="新密码"
              error={newPasswordError}
              hint={`至少 ${MIN_PASSWORD_LENGTH} 个字符，并且不能与当前密码相同。`}
            >
              {(id) => (
                <div className="stack" style={{ gap: 6 }}>
                  <div className="input-affix">
                    <input
                      id={id}
                      className="input"
                      type={showNewPassword ? "text" : "password"}
                      value={newPassword}
                      autoComplete="new-password"
                      onChange={(event) => setNewPassword(event.target.value)}
                    />
                    <button
                      type="button"
                      className="input-affix-button"
                      aria-label={showNewPassword ? "隐藏新密码" : "显示新密码"}
                      onClick={() => setShowNewPassword((current) => !current)}
                    >
                      {showNewPassword ? "隐藏" : "显示"}
                    </button>
                  </div>
                  {newPassword.length > 0 && (
                    <div className="password-strength" aria-live="polite">
                      <span className="password-strength-track">
                        <i
                          className={`password-strength-fill strength-${passwordStrength}`}
                          style={{ width: `${(passwordStrength / 4) * 100}%` }}
                        />
                      </span>
                      <span className="text-faint">强度：{passwordStrengthLabel}</span>
                    </div>
                  )}
                </div>
              )}
            </Field>
            <Field label="确认新密码" error={confirmPasswordError}>
              {(id) => (
                <input
                  id={id}
                  className="input"
                  type="password"
                  value={confirmPassword}
                  autoComplete="new-password"
                  onChange={(event) => setConfirmPassword(event.target.value)}
                />
              )}
            </Field>
          </div>
          <div className="row" style={{ justifyContent: "flex-end" }}>
            <Button type="submit" variant="primary" disabled={passwordSaving || passwordInvalid}>
              {passwordSaving && <span className="spinner" aria-hidden="true" />}
              {passwordSaving ? "修改中…" : "修改密码"}
            </Button>
          </div>
        </form>
      </section>

      <section className="section">
        <header className="section-head">
          <h2 className="section-title">配置备份</h2>
          <span className="section-desc">
            含分组、账号（含 Key）、模型与目标；不含请求记录，口令加密
          </span>
        </header>
        <div className="stack" style={{ gap: 16 }}>
          <div className="form-row-2">
            <Field label="导出：备份口令" hint="口令丢失即备份作废（Argon2id 加密）">
              {(id) => (
                <div className="row" style={{ gap: 8 }}>
                  <input
                    id={id}
                    className="input"
                    type="password"
                    value={exportPassword}
                    placeholder="设置一个强口令"
                    autoComplete="new-password"
                    onChange={(e) => setExportPassword(e.target.value)}
                  />
                  <Button
                    variant="primary"
                    onClick={() => void downloadBackup()}
                    disabled={exporting || !exportPassword}
                  >
                    {exporting ? "导出中…" : "导出备份"}
                  </Button>
                </div>
              )}
            </Field>
            <Field label="恢复：选择备份文件与口令" hint="会原子替换全部配置，成功后自动重新加载">
              {(id) => (
                <div className="row" style={{ gap: 8 }}>
                  <input
                    ref={fileInput}
                    id={id}
                    className="input"
                    type="file"
                    accept="application/json,.json"
                    onChange={(e) => setImportFile(e.target.files?.[0] ?? null)}
                  />
                  <input
                    className="input"
                    style={{ maxWidth: 160 }}
                    type="password"
                    placeholder="备份口令"
                    autoComplete="off"
                    value={importPassword}
                    onChange={(e) => setImportPassword(e.target.value)}
                  />
                  <Button
                    variant="danger"
                    onClick={() => setConfirmImport(true)}
                    disabled={importing || !importFile || !importPassword}
                  >
                    恢复
                  </Button>
                </div>
              )}
            </Field>
          </div>
        </div>
      </section>

      <section className="section">
        <header className="section-head">
          <h2 className="section-title">运行环境与版本</h2>
          {onOpenVersion && (
            <div className="section-actions">
              <Button size="sm" variant="secondary" onClick={onOpenVersion}>
                检查更新 / 一键升级
              </Button>
            </div>
          )}
        </header>
        <div className="table-wrap">
          <table className="data">
            <tbody>
                <tr>
                  <td className="text-faint" style={{ width: 200 }}>Akhub 版本</td>
                  <td className="mono">{settings.version}</td>
                </tr>
                <tr>
                  <td className="text-faint">内置能力目录版本</td>
                  <td className="mono">{settings.capability_catalog_revision}</td>
                </tr>
                <tr>
                  <td className="text-faint">协议适配层版本</td>
                  <td className="mono">{settings.adapter_version}</td>
                </tr>
                <tr>
                  <td className="text-faint">数据目录</td>
                  <td className="mono cell-truncate" title={data.overview.data_dir}>
                    {data.overview.data_dir}
                  </td>
                </tr>
                <tr>
                  <td className="text-faint">主密钥来源</td>
                  <td>
                    {data.overview.master_key_from_env ? (
                      "环境变量 AKHUB_MASTER_KEY"
                    ) : (
                      "数据目录密钥文件"
                    )}
                  </td>
                </tr>
              </tbody>
            </table>
        </div>
      </section>
      </>
      )}

      <ConfirmDialog
        open={confirmZero}
        title="关闭历史数据保留"
        danger
        confirmLabel="确认关闭保留"
        message="保留天数设为 0 会停止写入对应历史数据，运行指标只覆盖当天且重启清零。此变更不可逆，确定继续？"
        onClose={() => setConfirmZero(false)}
        onConfirm={() => void applySettingsPatch()}
      />

      <ConfirmDialog
        open={confirmSite !== null}
        title="删除站点凭据"
        danger
        confirmLabel="删除"
        message={
          <>
            删除「{confirmSite?.base_url}」后，使用该站点且没有单独填写凭据的账号
            将无法自动刷新倍率，直到重新配置为止。确定删除吗？
          </>
        }
        onClose={() => setConfirmSite(null)}
        onConfirm={() => {
          if (confirmSite) void removeSite(confirmSite.base_url);
        }}
      />

      <ConfirmDialog
        open={confirmSub2Site !== null}
        title="删除 Sub2API 站点会话"
        danger
        confirmLabel="删除"
        message={
          <>
            删除「{confirmSub2Site?.base_url}」后，该站点下依赖登录态拉取模型广场的账号将回退为匿名拉取（若上游强制登录则会同步按次价格失败）。确定删除吗？
          </>
        }
        onClose={() => setConfirmSub2Site(null)}
        onConfirm={() => {
          if (confirmSub2Site) void removeSub2Site(confirmSub2Site.base_url);
        }}
      />

      <ConfirmDialog
        open={confirmImport}
        title="恢复配置备份"
        danger
        confirmLabel={importing ? "恢复中…" : "恢复"}
        requireText="恢复"
        requireLabel="请输入「恢复」以确认整体替换"
        message={
          <>
            恢复会<b>整体替换</b>当前全部分组、账号、下游模型与调度目标，现有配置不可找回。
            恢复成功后当前页面的其它管理员会话依然有效。
            <br />
            <br />
            确定要用「{importFile?.name}」恢复吗？
          </>
        }
        onClose={() => setConfirmImport(false)}
        onConfirm={() => void restoreBackup()}
      />
    </div>
  );
}

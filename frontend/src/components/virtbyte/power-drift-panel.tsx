import type { ManagedVm } from "@/api/types";
import { Alert, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { useToast } from "@/hooks/use-toast";
import type { MessageKey } from "@/lib/i18n";
import { usePowerDecision } from "@/queries/compute";
import { ReviewRow } from "./form-bits";
import { useI18n } from "./i18n-provider";
import { StatusBadge } from "./status-badge";

const taskLabels: Record<string, MessageKey> = {
  start: "workloads.startVm",
  shutdown: "workloads.gracefulShutdown",
  force_stop: "workloads.forceStop",
  reboot: "coreUi.console.reboot",
  force_reboot: "coreUi.console.forceReboot",
};

export function PowerDriftPanel({ vm, projectId, admin }: { vm: ManagedVm; projectId: string; admin: boolean }) {
  const { t, formatAge, formatAbsolute } = useI18n();
  const { toast } = useToast();
  const mutation = usePowerDecision(projectId);
  const drift = vm.power_drift;
  const state = vm.observed_state;
  const task = drift?.last_task_kind;
  const canAccept = state === "running" || state === "stopped";
  const disabled = mutation.isPending || vm.stale || vm.active_task_id != null ||
    drift?.state_changed_at_unix_ms == null || (!canAccept && state !== "paused");

  function decide(decision: "repair" | "accept") {
    mutation.mutate({ vm, decision }, {
      onSuccess: ({ task }) => toast({
        title: t(task ? "vmOps.manage.reconcileQueued" : "vmOps.manage.intentUpdated"),
        description: vm.display_name,
      }),
    });
  }

  return (
    <Alert className="space-y-3">
      <AlertTitle className="flex items-center gap-2">
        <StatusBadge status="power_mismatch" />
        {vm.stale && <StatusBadge status="stale" />}
        {vm.active_task_id && <span>{t("computeCatalog.workloads.taskActive")}</span>}
      </AlertTitle>
      <dl>
        <ReviewRow label={t("vmOps.manage.desiredPower")} value={<StatusBadge status={vm.desired_power} />} />
        <ReviewRow label={t("vmOps.manage.hostPower")} value={<StatusBadge status={state ?? "unknown"} />} />
        <ReviewRow label={t("vmOps.manage.hostObservation")} value={
          <span title={formatAbsolute(drift?.observed_at_unix_ms)}>{formatAge(drift?.observed_at_unix_ms)}</span>
        } />
        <ReviewRow label={t("vmOps.manage.powerChanged")} value={formatAbsolute(drift?.state_changed_at_unix_ms)} />
        <ReviewRow label={t("vmOps.manage.lastPowerTask")} value={
          task ? <>{t(taskLabels[task])} · {formatAbsolute(drift?.last_task_at_unix_ms)}</> : "—"
        } />
      </dl>
      {admin && vm.deleted_at_unix_ms == null && (
        <>
          {canAccept && <p className="text-sm text-muted-foreground">{t("vmOps.manage.keepHint")}</p>}
          <div className="flex flex-wrap gap-2">
            <Button size="sm" disabled={disabled} onClick={() => decide("repair")}>
              {t(vm.desired_power === "running" ? "vmOps.manage.startVm" : "workloads.gracefulShutdown")}
            </Button>
            {canAccept && (
              <Button size="sm" variant="outline" disabled={disabled} onClick={() => decide("accept")}>
                {t(state === "stopped" ? "vmOps.manage.keepStopped" : "vmOps.manage.keepRunning")}
              </Button>
            )}
          </div>
          {mutation.error && <p role="alert" className="text-destructive">{mutation.error.message}</p>}
        </>
      )}
    </Alert>
  );
}

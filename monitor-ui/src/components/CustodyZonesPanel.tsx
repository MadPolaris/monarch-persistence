import { useState, type ReactElement } from "react";
import { ArrowRightLeft, Boxes, Clock, Layers, ShieldAlert } from "lucide-react";
import { MonitorStatusLabels, MonitorThresholds } from "../protocol/monitorConstants";
import {
  formatDurationMs,
  formatNumber,
  formatUtcTimeWithTz,
} from "../protocol/monitorFormatters";
import type {
  CustodyEntryRow,
  CustodyPartitionRow,
  CustodyPoolView,
  CustodyReBatchView,
  DeliveryTransferView,
  SpatialConservationSummary,
} from "../protocol/readSideSchemas";
import { isTransferActive } from "../state/monitorStateMachine";

export interface CustodyZonesPanelProps {
  readonly custodyPools: ReadonlyArray<CustodyPoolView>;
  readonly deliveryTransfers: ReadonlyArray<DeliveryTransferView>;
  readonly custodyReBatches: ReadonlyArray<CustodyReBatchView>;
  readonly spatialSummary: SpatialConservationSummary;
  readonly referenceNowMillis: number;
  readonly highlightedLotId: string | undefined;
  readonly highlightedLotAliasIds?: ReadonlySet<string> | undefined;
  readonly onHighlightLot: (lotId: string) => void;
}

function matchesHighlightedLot(
  candidateLotId: string,
  highlightedLotId: string | undefined,
  highlightedLotAliasIds: ReadonlySet<string> | undefined
): boolean {
  if (highlightedLotId === undefined) {
    return false;
  }
  return (
    candidateLotId === highlightedLotId ||
    (highlightedLotAliasIds !== undefined && highlightedLotAliasIds.has(candidateLotId))
  );
}

function pctOf(value: number, maxCap: number): number {
  if (maxCap <= 0) {
    return 0;
  }
  return Math.min(
    MonitorThresholds.PercentScale,
    Math.round((value * MonitorThresholds.PercentScale) / maxCap)
  );
}

function dwellBadgeClass(level: CustodyEntryRow["dwellAlertLevel"]): string {
  switch (level) {
    case MonitorStatusLabels.DwellAlertEscalated:
      return "border-err-bd bg-err-bg text-err font-semibold";
    case MonitorStatusLabels.DwellAlertWarning:
      return "border-warn-bd bg-warn-bg text-warn font-semibold";
    case MonitorStatusLabels.DwellAlertNone:
      return "border-line-2 bg-surface-2 text-text-muted";
  }
}

function poolPhaseBadgeClass(phase: CustodyPoolView["poolPhase"]): string {
  switch (phase) {
    case MonitorStatusLabels.PoolPhaseActive:
      return "border-ok-bd bg-ok-bg text-ok";
    case MonitorStatusLabels.PoolPhaseDraining:
      return "border-warn-bd bg-warn-bg text-warn";
    case MonitorStatusLabels.PoolPhaseClosed:
      return "border-line-2 bg-surface-2 text-text-muted";
  }
}

function transferStageBadgeClass(stage: DeliveryTransferView["custodyStage"]): string {
  switch (stage) {
    case MonitorStatusLabels.TransferStageInTransit:
    case MonitorStatusLabels.TransferStageDepositing:
      return "border-info-bd bg-info-bg text-info font-semibold";
    case MonitorStatusLabels.TransferStagePlanned:
    case MonitorStatusLabels.TransferStageAcquiring:
      return "border-warn-bd bg-warn-bg text-warn";
    case MonitorStatusLabels.TransferStageDelivered:
      return "border-ok-bd bg-ok-bg text-ok";
    case MonitorStatusLabels.TransferStageAbortedAtSource:
      return "border-err-bd bg-err-bg text-err";
  }
}

function DualCapacityBar({
  label,
  testId,
  occupied,
  reserved,
  maxCap,
  occColorClass,
  resColorClass,
}: {
  readonly label: string;
  readonly testId: string;
  readonly occupied: number;
  readonly reserved: number;
  readonly maxCap: number;
  readonly occColorClass: string;
  readonly resColorClass: string;
}): ReactElement {
  const occPct = pctOf(occupied, maxCap);
  const resPct = Math.min(MonitorThresholds.PercentScale - occPct, pctOf(reserved, maxCap));
  const used = occupied + reserved;

  return (
    <div className="flex flex-col gap-0.5">
      <div className="flex items-center justify-between text-[9px] text-text-secondary">
        <span>{label}</span>
        <span data-testid={testId} className="font-semibold text-text-primary">
          {formatNumber(occupied)}+{formatNumber(reserved)}/{formatNumber(maxCap)} (
          {pctOf(used, maxCap)}%)
        </span>
      </div>
      <div className="h-1.5 w-full rounded bg-surface-2 overflow-hidden flex border border-line-1">
        <div style={{ width: `${occPct}%` }} className={`${occColorClass} h-full`} />
        <div style={{ width: `${resPct}%` }} className={`${resColorClass} h-full`} />
      </div>
    </div>
  );
}

function PartitionRowBar({
  poolId,
  part,
}: {
  readonly poolId: string;
  readonly part: CustodyPartitionRow;
}): ReactElement {
  const itemOccPct = pctOf(part.occupiedItems, part.maxTotalItems);
  const itemResPct = Math.min(
    MonitorThresholds.PercentScale - itemOccPct,
    pctOf(part.reservedItems, part.maxTotalItems)
  );
  return (
    <div
      data-testid={`custody-partition-${poolId}-${part.partitionId}`}
      className="px-1.5 py-1 rounded bg-surface-1 border border-line-1 flex flex-col gap-0.5 text-[9px]"
    >
      <div className="flex items-center justify-between gap-1">
        <span className="font-semibold text-text-primary truncate">{part.partitionId}</span>
        <span className="text-text-muted shrink-0">
          SL {part.occupiedSlots}+{part.reservedSlots}/{part.maxBatchSlots} · IT{" "}
          {formatNumber(part.occupiedItems)}+{formatNumber(part.reservedItems)}/
          {formatNumber(part.maxTotalItems)}
        </span>
      </div>
      <div className="h-1 w-full rounded bg-canvas overflow-hidden flex">
        <div style={{ width: `${itemOccPct}%` }} className="bg-ok h-full" />
        <div style={{ width: `${itemResPct}%` }} className="bg-bp h-full" />
      </div>
    </div>
  );
}

function CustodyEntryButton({
  entry,
  referenceNowMillis,
  highlighted,
  onHighlightLot,
}: {
  readonly entry: CustodyEntryRow;
  readonly referenceNowMillis: number;
  readonly highlighted: boolean;
  readonly onHighlightLot: (lotId: string) => void;
}): ReactElement {
  const dwellMillis =
    entry.storedAtMillis !== undefined && referenceNowMillis > entry.storedAtMillis
      ? referenceNowMillis - entry.storedAtMillis
      : 0;
  const timingText =
    entry.slotState === MonitorStatusLabels.SlotStateReserved
      ? `LEASE ${formatUtcTimeWithTz(entry.reservationExpiresAtMillis ?? 0)}`
      : `WAIT ${formatDurationMs(dwellMillis)}`;

  return (
    <button
      type="button"
      data-testid={`custody-entry-${entry.slotId}`}
      onClick={() => {
        onHighlightLot(entry.originalLotId);
      }}
      className={`w-full text-left px-1.5 py-1 rounded border text-[9px] flex items-center justify-between gap-1 transition-colors ${
        highlighted
          ? "border-warn bg-warn-bg text-text-primary"
          : "border-line-1 bg-surface-1 hover:border-info text-text-secondary"
      }`}
    >
      <span className="truncate">
        <strong className="text-text-primary">{entry.slotId}</strong> · {entry.processBatchId} ·{" "}
        <span className="text-info">{entry.lotId}</span> ({formatNumber(entry.itemCount)})
      </span>
      <span className="flex items-center gap-1 shrink-0">
        <span className="text-text-muted">{entry.slotState}</span>
        <span
          data-testid={`custody-entry-dwell-${entry.slotId}`}
          className={`px-1 py-0.2 rounded border ${dwellBadgeClass(entry.dwellAlertLevel)}`}
        >
          {timingText} · {entry.dwellAlertLevel}
        </span>
      </span>
    </button>
  );
}

function CustodyPoolCard({
  pool,
  referenceNowMillis,
  highlightedLotId,
  highlightedLotAliasIds,
  onHighlightLot,
}: {
  readonly pool: CustodyPoolView;
  readonly referenceNowMillis: number;
  readonly highlightedLotId: string | undefined;
  readonly highlightedLotAliasIds: ReadonlySet<string> | undefined;
  readonly onHighlightLot: (lotId: string) => void;
}): ReactElement {
  return (
    <div
      data-testid={`custody-pool-card-${pool.poolId}`}
      className="p-2 rounded border border-line-1 bg-canvas flex flex-col gap-1.5"
    >
      <div className="flex items-center justify-between gap-1 text-[10px]">
        <div className="flex items-center gap-1 min-w-0">
          <span className="font-bold text-text-primary truncate">{pool.poolId}</span>
          <span className="px-1 py-0.2 rounded border border-info-bd bg-info-bg text-info text-[9px] shrink-0">
            {pool.zoneKind}
            {pool.boundAreaId === undefined ? "" : ` · ${pool.boundAreaId}`}
          </span>
        </div>
        <span
          className={`px-1.5 py-0.2 rounded border text-[9px] font-semibold shrink-0 ${poolPhaseBadgeClass(
            pool.poolPhase
          )}`}
        >
          {pool.poolPhase}
        </span>
      </div>

      <div className="grid grid-cols-2 gap-2">
        <DualCapacityBar
          label="SLOTS (OCC+RES)"
          testId={`custody-pool-slots-${pool.poolId}`}
          occupied={pool.occupiedSlots}
          reserved={pool.reservedSlots}
          maxCap={pool.maxBatchSlots}
          occColorClass="bg-info"
          resColorClass="bg-warn"
        />
        <DualCapacityBar
          label="ITEMS (OCC+RES)"
          testId={`custody-pool-items-${pool.poolId}`}
          occupied={pool.occupiedItems}
          reserved={pool.reservedItems}
          maxCap={pool.maxTotalItems}
          occColorClass="bg-ok"
          resColorClass="bg-bp"
        />
      </div>

      {pool.partitions.length > 0 ? (
        <div className="grid grid-cols-2 gap-1">
          {pool.partitions.map((part) => (
            <PartitionRowBar key={part.partitionId} poolId={pool.poolId} part={part} />
          ))}
        </div>
      ) : null}

      <div className="flex flex-col gap-1">
        <div className="flex items-center justify-between text-[9px] text-text-muted">
          <span className="flex items-center gap-1">
            <Clock className="w-2.5 h-2.5" />
            DWELL ENTRIES ({pool.entries.length}) · CLICK TO HIGHLIGHT LOT
          </span>
        </div>
        {pool.entries.length === 0 ? (
          <div className="text-[9px] text-text-muted italic">No staged or reserved slots.</div>
        ) : (
          pool.entries.map((entry) => (
            <CustodyEntryButton
              key={entry.slotId}
              entry={entry}
              referenceNowMillis={referenceNowMillis}
              highlighted={
                matchesHighlightedLot(
                  entry.originalLotId,
                  highlightedLotId,
                  highlightedLotAliasIds
                ) || matchesHighlightedLot(entry.lotId, highlightedLotId, highlightedLotAliasIds)
              }
              onHighlightLot={onHighlightLot}
            />
          ))
        )}
      </div>
    </div>
  );
}

function ActiveTransfersList({
  transfers,
  showAll,
  highlightedLotId,
  highlightedLotAliasIds,
  onToggleShowAll,
  onHighlightLot,
}: {
  readonly transfers: ReadonlyArray<DeliveryTransferView>;
  readonly showAll: boolean;
  readonly highlightedLotId: string | undefined;
  readonly highlightedLotAliasIds: ReadonlySet<string> | undefined;
  readonly onToggleShowAll: () => void;
  readonly onHighlightLot: (lotId: string) => void;
}): ReactElement {
  const activeCount = transfers.filter(isTransferActive).length;
  const visible = showAll ? transfers : transfers.filter(isTransferActive);

  return (
    <div data-testid="active-transfers-section" className="flex flex-col gap-1">
      <div className="flex items-center justify-between text-[10px] text-text-secondary">
        <span className="font-semibold text-text-primary flex items-center gap-1">
          <ArrowRightLeft className="w-3 h-3 text-info" />
          ACTIVE TRANSFERS ({activeCount}/{transfers.length})
        </span>
        {transfers.length > activeCount ? (
          <button
            type="button"
            data-testid="btn-toggle-all-transfers"
            onClick={onToggleShowAll}
            className="text-[9px] px-1.5 py-0.5 rounded border border-line-2 bg-canvas text-text-muted hover:text-text-primary"
          >
            {showAll ? "ACTIVE ONLY" : "SHOW ALL"}
          </button>
        ) : null}
      </div>

      {visible.length === 0 ? (
        <div className="text-[9px] text-text-muted px-2 py-1 rounded border border-dashed border-line-1">
          No active delivery transfers.
        </div>
      ) : (
        visible.map((t) => {
          const isHighlighted = matchesHighlightedLot(
            t.lotId,
            highlightedLotId,
            highlightedLotAliasIds
          );
          const needsVerify = t.verificationStatus === MonitorStatusLabels.VerificationRequired;
          return (
            <button
              key={t.transferId}
              type="button"
              data-testid={`transfer-row-${t.transferId}`}
              data-highlighted={isHighlighted ? "true" : "false"}
              onClick={() => {
                onHighlightLot(t.lotId);
              }}
              className={`w-full text-left px-2 py-1 rounded border text-[9px] flex items-center justify-between gap-1.5 transition-colors ${
                needsVerify
                  ? "border-err-bd bg-err-bg text-err"
                  : isHighlighted
                    ? "border-warn bg-warn-bg text-text-primary"
                    : "border-line-1 bg-canvas hover:border-info text-text-secondary"
              }`}
            >
              <span className="truncate">
                <strong className="text-text-primary">{t.transferId}</strong> · {t.processBatchId} ·{" "}
                <span className="text-info">{t.lotId}</span> ({formatNumber(t.itemCount)}) ·{" "}
                {t.sourceLocation} → {t.destLocation}
                {t.conveyanceUnitId === undefined ? "" : ` [${t.conveyanceUnitId}]`}
              </span>
              <span className="flex items-center gap-1 shrink-0">
                {needsVerify ? (
                  <span className="flex items-center gap-0.5 text-err font-bold">
                    <ShieldAlert className="w-3 h-3" />
                    {t.faultReason ?? "VERIFY"}
                  </span>
                ) : null}
                <span
                  className={`px-1.5 py-0.2 rounded border ${transferStageBadgeClass(
                    t.custodyStage
                  )}`}
                >
                  {t.custodyStage} · {t.destBinding}
                </span>
              </span>
            </button>
          );
        })
      )}
    </div>
  );
}

/**
 * Column 4b: Spatial Custody Zones (`CustodyPoolView`), Partition Dual-Cap Bars,
 * Dwell List with Live Wait Duration, Click-to-Highlight Lot, Active Transfers
 * (`DeliveryTransferView`), and ReBatch Sagas (`CustodyReBatchView`).
 */
export function CustodyZonesPanel({
  custodyPools,
  deliveryTransfers,
  custodyReBatches,
  spatialSummary,
  referenceNowMillis,
  highlightedLotId,
  highlightedLotAliasIds,
  onHighlightLot,
}: CustodyZonesPanelProps): ReactElement {
  const [showAllTransfers, setShowAllTransfers] = useState(false);
  const activeTransfersCount = deliveryTransfers.filter(isTransferActive).length;

  return (
    <div
      data-testid="custody-zones-panel"
      className="flex flex-col gap-2 p-3 rounded border border-line-1 bg-surface-2 overflow-hidden"
    >
      <div className="flex items-center justify-between gap-2 border-b border-line-1 pb-1 text-xs">
        <span className="font-semibold text-text-primary flex items-center gap-1.5">
          <Boxes className="w-3.5 h-3.5 text-ok" />
          CUSTODY ZONES & TRANSFERS
        </span>
        <span data-testid="custody-zones-summary" className="text-[10px] text-text-secondary">
          {custodyPools.length} POOLS · STAGED {formatNumber(spatialSummary.custodyPoolItems)} ·
          TRANSIT {formatNumber(spatialSummary.inTransitItems)} ({activeTransfersCount})
        </span>
      </div>

      <div className="flex flex-col gap-1.5 max-h-[190px] overflow-y-auto pr-1">
        {custodyPools.length === 0 ? (
          <div className="text-[10px] text-text-muted p-2 text-center border border-dashed border-line-1 rounded">
            No custody pools registered in current snapshot.
          </div>
        ) : (
          custodyPools.map((pool) => (
            <CustodyPoolCard
              key={pool.poolId}
              pool={pool}
              referenceNowMillis={referenceNowMillis}
              highlightedLotId={highlightedLotId}
              highlightedLotAliasIds={highlightedLotAliasIds}
              onHighlightLot={onHighlightLot}
            />
          ))
        )}
      </div>

      <div className="max-h-[100px] overflow-y-auto pr-1 pt-1 border-t border-line-1">
        <ActiveTransfersList
          transfers={deliveryTransfers}
          showAll={showAllTransfers}
          highlightedLotId={highlightedLotId}
          highlightedLotAliasIds={highlightedLotAliasIds}
          onToggleShowAll={() => {
            setShowAllTransfers((prev) => !prev);
          }}
          onHighlightLot={onHighlightLot}
        />
      </div>

      {custodyReBatches.length > 0 ? (
        <div
          data-testid="custody-rebatches-section"
          className="pt-1 border-t border-line-1 flex flex-col gap-1 text-[9px]"
        >
          <span className="font-semibold text-text-primary flex items-center gap-1">
            <Layers className="w-3 h-3 text-bp" />
            RE-BATCH SAGAS ({custodyReBatches.length})
          </span>
          {custodyReBatches.map((rb) => {
            const isHighlighted = matchesHighlightedLot(
              rb.lotId,
              highlightedLotId,
              highlightedLotAliasIds
            );
            return (
              <button
                key={rb.reBatchId}
                type="button"
                data-testid={`rebatch-row-${rb.reBatchId}`}
                data-highlighted={isHighlighted ? "true" : "false"}
                onClick={() => {
                  onHighlightLot(rb.lotId);
                }}
                className={`w-full text-left px-2 py-0.5 rounded border flex items-center justify-between transition-colors ${
                  isHighlighted
                    ? "border-warn bg-warn-bg text-text-primary"
                    : "border-line-1 bg-canvas hover:border-info text-text-secondary"
                }`}
              >
                <span>
                  <strong className="text-text-primary">{rb.reBatchId}</strong> · {rb.lotId} ·{" "}
                  {formatNumber(rb.sourceItemsTotal)} → {formatNumber(rb.targetItemsTotal)}
                </span>
                <span className="text-bp font-semibold">
                  {rb.reBatchPhase} ({rb.verificationStatus})
                </span>
              </button>
            );
          })}
        </div>
      ) : null}
    </div>
  );
}

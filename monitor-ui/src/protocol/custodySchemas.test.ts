import { describe, expect, it } from "vitest";
import {
  AreaQueuedBatchRowSchema,
  CustodyEntryRowSchema,
  CustodyPartitionRowSchema,
  CustodyPoolViewSchema,
  CustodyReBatchViewSchema,
  DeliveryTransferViewSchema,
  EquipmentUnitRowSchema,
  decodeValue,
} from "./readSideSchemas";
import {
  CustodyPoolsQueryResponseSchema,
  DeliveryTransfersQueryResponseSchema,
  MonitorSnapshotResponseSchema,
} from "./readSideApiSchemas";

function validPartition(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    partitionId: "PART-1",
    maxBatchSlots: 4,
    maxTotalItems: 100,
    occupiedSlots: 1,
    reservedSlots: 0,
    occupiedItems: 20,
    reservedItems: 0,
    occupiedAmountMinor: 2000,
    reservedAmountMinor: 0,
    ...overrides,
  };
}

function validOccupiedEntry(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    slotId: "SLOT-1",
    partitionId: "PART-1",
    processBatchId: "PB-1",
    workOrderId: "WO-1",
    lotId: "LOT-1",
    originalLotId: "LOT-1",
    entryId: "ENT-1",
    reservationId: "RES-1",
    itemCount: 20,
    amountMinor: 2000,
    slotState: "Occupied",
    dwellAlertLevel: "Warning",
    storedAtMillis: 1700001000000,
    ...overrides,
  };
}

function validPool(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    poolId: "POOL-1",
    zoneKind: "AreaOutput",
    boundAreaId: "AREA-01",
    poolPhase: "Active",
    maxBatchSlots: 6,
    maxTotalItems: 200,
    occupiedSlots: 1,
    reservedSlots: 0,
    occupiedItems: 20,
    reservedItems: 0,
    occupiedAmountMinor: 2000,
    reservedAmountMinor: 0,
    partitions: [validPartition()],
    entries: [validOccupiedEntry()],
    updatedAtMillis: 1700001000000,
    lastGlobalSeq: 10,
    ...overrides,
  };
}

function validTransfer(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    transferId: "XFER-1",
    processBatchId: "PB-1",
    workOrderId: "WO-1",
    lotId: "LOT-1",
    itemCount: 15,
    amountMinor: 1500,
    custodyStage: "InTransit",
    destBinding: "Reserved",
    verificationStatus: "Clear",
    sourceLocation: "POOL-1",
    destLocation: "POOL-2",
    reservationId: "RES-9",
    leaseExpiresAtMillis: 1700005000000,
    attemptEpoch: 1,
    divertCount: 0,
    updatedAtMillis: 1700001000000,
    lastGlobalSeq: 10,
    ...overrides,
  };
}

function validReBatch(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    reBatchId: "RB-1",
    workOrderId: "WO-1",
    lotId: "LOT-1",
    reBatchPhase: "Completed",
    verificationStatus: "Clear",
    sourceProcessBatchIds: ["PB-SRC-1"],
    targetProcessBatchIds: ["PB-TGT-1"],
    sourceItemsTotal: 30,
    targetItemsTotal: 30,
    sourceAmountMinorTotal: 3000,
    targetAmountMinorTotal: 3000,
    lineageReceiptId: "LIN-1",
    updatedAtMillis: 1700001000000,
    lastGlobalSeq: 10,
    ...overrides,
  };
}

function validBusyUnit(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    equipmentId: "DEV-1",
    areaId: "AREA-01",
    executionState: "Running",
    occupancyPhase: "Occupied",
    activeAreaBatchId: "EAB-1",
    taskRunEpoch: 1,
    transitionEpoch: 1,
    heartbeatLost: false,
    verificationRequired: false,
    keepAliveAlert: false,
    pendingOutboxCount: 0,
    capabilities: ["Start", "Pause"],
    activeWorkOrderId: "WO-1",
    activeLotId: "LOT-1",
    activeItemCount: 10,
    ...overrides,
  };
}

describe("custodySchemas & EquipmentUnitRowSchema — fail-closed boundary decoding (R-30 / R-38)", () => {
  it("validates CustodyPoolView zoneKind, Closed cleanliness (global + partition), uniqueness, cap/usage bounds, and audit pairing", () => {
    expect(decodeValue(validPool(), CustodyPoolViewSchema).ok).toBe(true);

    // Clean Closed pool passes
    const cleanClosed = validPool({
      poolPhase: "Closed",
      occupiedSlots: 0,
      reservedSlots: 0,
      occupiedItems: 0,
      reservedItems: 0,
      occupiedAmountMinor: 0,
      reservedAmountMinor: 0,
      partitions: [
        validPartition({
          occupiedSlots: 0,
          reservedSlots: 0,
          occupiedItems: 0,
          reservedItems: 0,
          occupiedAmountMinor: 0,
          reservedAmountMinor: 0,
        }),
      ],
      entries: [],
      auditOperatorId: "op-1",
      auditReason: "decommission",
    });
    expect(decodeValue(cleanClosed, CustodyPoolViewSchema).ok).toBe(true);

    // Zone binding probes
    expect(decodeValue(validPool({ zoneKind: "AreaOutput", boundAreaId: undefined }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ zoneKind: "AreaStaging", boundAreaId: undefined }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ zoneKind: "SharedStaging", boundAreaId: "AREA-01" }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ zoneKind: "SharedStaging", boundAreaId: undefined }), CustodyPoolViewSchema).ok).toBe(true);

    // Closed pool dirty global counters / non-empty entries
    expect(decodeValue({ ...cleanClosed, occupiedSlots: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, reservedSlots: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, occupiedItems: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, reservedItems: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, occupiedAmountMinor: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, reservedAmountMinor: 1 }, CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue({ ...cleanClosed, entries: [validOccupiedEntry()] }, CustodyPoolViewSchema).ok).toBe(false);

    // Closed pool dirty partition counters (Finding #3 parity with SpatialPoolStructuralChecks)
    const dirtyPartFields = [
      "occupiedSlots",
      "reservedSlots",
      "occupiedItems",
      "reservedItems",
      "occupiedAmountMinor",
      "reservedAmountMinor",
    ] as const;
    for (const field of dirtyPartFields) {
      const dirtyClosed = {
        ...cleanClosed,
        partitions: [
          validPartition({
            occupiedSlots: 0,
            reservedSlots: 0,
            occupiedItems: 0,
            reservedItems: 0,
            occupiedAmountMinor: 0,
            reservedAmountMinor: 0,
            [field]: 1,
          }),
        ],
      };
      expect(decodeValue(dirtyClosed, CustodyPoolViewSchema).ok).toBe(false);
    }

    // Partition structural bounds & partition usage <= global usage (Finding #3)
    expect(decodeValue(validPool({ partitions: [] }), CustodyPoolViewSchema).ok).toBe(false);
    expect(
      decodeValue(
        validPool({ partitions: [validPartition(), validPartition()] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({ partitions: [validPartition({ maxBatchSlots: 7 })] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({ partitions: [validPartition({ maxTotalItems: 201 })] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);

    // Partition usage exceeding global usage (single-field isolation)
    const partExceedsCases: ReadonlyArray<Record<string, unknown>> = [
      { occupiedSlots: 2 },
      { reservedSlots: 1 },
      { occupiedItems: 21 },
      { reservedItems: 1 },
      { occupiedAmountMinor: 2001 },
      { reservedAmountMinor: 1 },
    ];
    for (const partOver of partExceedsCases) {
      expect(
        decodeValue(
          validPool({ partitions: [validPartition(partOver)] }),
          CustodyPoolViewSchema
        ).ok
      ).toBe(false);
    }

    // Entry partition reference & uniqueness (slotId, reservationId, entryId, processBatchId)
    expect(
      decodeValue(
        validPool({ entries: [validOccupiedEntry({ partitionId: "PART-UNKNOWN" })] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    const secondEntry = validOccupiedEntry({
      slotId: "SLOT-2",
      reservationId: "RES-2",
      entryId: "ENT-2",
      processBatchId: "PB-2",
    });
    expect(
      decodeValue(validPool({ entries: [validOccupiedEntry(), secondEntry] }), CustodyPoolViewSchema).ok
    ).toBe(true);
    expect(
      decodeValue(
        validPool({ entries: [validOccupiedEntry(), { ...secondEntry, slotId: "SLOT-1" }] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({ entries: [validOccupiedEntry(), { ...secondEntry, reservationId: "RES-1" }] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({ entries: [validOccupiedEntry(), { ...secondEntry, entryId: "ENT-1" }] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({ entries: [validOccupiedEntry(), { ...secondEntry, processBatchId: "PB-1" }] }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);

    // Global cap & audit pair probes
    expect(decodeValue(validPool({ occupiedSlots: 4, reservedSlots: 3 }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ occupiedItems: 120, reservedItems: 81 }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ auditOperatorId: "op-1" }), CustodyPoolViewSchema).ok).toBe(false);
    expect(decodeValue(validPool({ auditReason: "drain" }), CustodyPoolViewSchema).ok).toBe(false);
  });

  it("validates CustodyEntryRow option pairing across Reserved, Occupied, and LockedForReBatch", () => {
    const validReserved = {
      slotId: "SLOT-R",
      partitionId: "PART-1",
      processBatchId: "PB-R",
      workOrderId: "WO-1",
      lotId: "LOT-1",
      originalLotId: "LOT-1",
      reservationId: "RES-R",
      itemCount: 10,
      amountMinor: 1000,
      slotState: "Reserved",
      dwellAlertLevel: "None",
      reservationExpiresAtMillis: 1700005000000,
    };
    expect(decodeValue(validReserved, CustodyEntryRowSchema).ok).toBe(true);
    expect(decodeValue({ ...validReserved, reservationExpiresAtMillis: undefined }, CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validReserved, reservationExpiresAtMillis: 0 }, CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validReserved, dwellAlertLevel: "Warning" }, CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validReserved, entryId: "ENT-BAD" }, CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validReserved, storedAtMillis: 1700001000000 }, CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validReserved, reBatchId: "RB-BAD" }, CustodyEntryRowSchema).ok).toBe(false);

    // Occupied probes
    expect(decodeValue(validOccupiedEntry(), CustodyEntryRowSchema).ok).toBe(true);
    expect(decodeValue(validOccupiedEntry({ entryId: undefined }), CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue(validOccupiedEntry({ storedAtMillis: undefined }), CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue(validOccupiedEntry({ storedAtMillis: 0 }), CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue(validOccupiedEntry({ reservationExpiresAtMillis: 1700005000000 }), CustodyEntryRowSchema).ok).toBe(false);
    expect(decodeValue(validOccupiedEntry({ reBatchId: "RB-UNEXPECTED" }), CustodyEntryRowSchema).ok).toBe(false);

    // LockedForReBatch probes
    expect(
      decodeValue(validOccupiedEntry({ slotState: "LockedForReBatch", reBatchId: "RB-1" }), CustodyEntryRowSchema).ok
    ).toBe(true);
    expect(
      decodeValue(validOccupiedEntry({ slotState: "LockedForReBatch", reBatchId: undefined }), CustodyEntryRowSchema).ok
    ).toBe(false);
  });

  it("validates DeliveryTransferView stage, binding, lease, verification, faultReason, and resolution invariants", () => {
    expect(decodeValue(validTransfer(), DeliveryTransferViewSchema).ok).toBe(true);
    expect(
      decodeValue(
        validTransfer({ sourceLocation: "POOL-1", destLocation: " POOL-1 " }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);

    // Binding vs reservationId/leaseExpiresAtMillis
    expect(decodeValue(validTransfer({ reservationId: undefined }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ leaseExpiresAtMillis: undefined }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ leaseExpiresAtMillis: 0 }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(
      decodeValue(
        validTransfer({ destBinding: "Unbound", reservationId: "RES-9", leaseExpiresAtMillis: undefined }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ destBinding: "Unbound", reservationId: undefined, leaseExpiresAtMillis: 1700005000000 }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);

    // Stage vs destBinding
    const unbound = { destBinding: "Unbound", reservationId: undefined, leaseExpiresAtMillis: undefined };
    expect(decodeValue(validTransfer({ custodyStage: "Planned", ...unbound }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ custodyStage: "Acquiring", ...unbound }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ custodyStage: "Depositing", ...unbound }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ custodyStage: "Delivered" }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(decodeValue(validTransfer({ custodyStage: "AbortedAtSource" }), DeliveryTransferViewSchema).ok).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "Delivered", ...unbound, resolution: "ConfirmedDelivered" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(true);

    // Verification & faultReason & resolution
    expect(
      decodeValue(
        validTransfer({ custodyStage: "Planned", verificationStatus: "VerificationRequired", faultReason: "err" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "Delivered", ...unbound, verificationStatus: "VerificationRequired", faultReason: "err" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "InTransit", verificationStatus: "VerificationRequired", faultReason: undefined }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "InTransit", resolution: "ConfirmedDelivered" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "Delivered", ...unbound, resolution: "ConfirmedReturnedToSource" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validTransfer({ custodyStage: "AbortedAtSource", ...unbound, resolution: "ConfirmedDelivered" }),
        DeliveryTransferViewSchema
      ).ok
    ).toBe(false);
  });

  it("validates CustodyReBatchView membership, phase/verification, totals conservation, and resolution invariants", () => {
    expect(decodeValue(validReBatch(), CustodyReBatchViewSchema).ok).toBe(true);
    expect(decodeValue(validReBatch({ sourceProcessBatchIds: [] }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(decodeValue(validReBatch({ targetProcessBatchIds: [] }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(decodeValue(validReBatch({ sourceProcessBatchIds: ["PB-A", "PB-A"] }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(decodeValue(validReBatch({ targetProcessBatchIds: ["PB-B", "PB-B"] }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(
      decodeValue(
        validReBatch({ sourceProcessBatchIds: ["PB-A"], targetProcessBatchIds: ["PB-A"] }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);

    // Verification & faultReason
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "LockingSources",
          targetItemsTotal: 0,
          targetAmountMinorTotal: 0,
          verificationStatus: "VerificationRequired",
          faultReason: "lock-timeout",
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "Completed",
          verificationStatus: "VerificationRequired",
          faultReason: "late",
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "CommittingLineage",
          targetItemsTotal: 0,
          targetAmountMinorTotal: 0,
          verificationStatus: "VerificationRequired",
          faultReason: undefined,
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "CommittingLineage",
          targetItemsTotal: 0,
          targetAmountMinorTotal: 0,
          verificationStatus: "VerificationRequired",
          faultReason: "commit-timeout",
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(true);

    // Totals & resolution
    expect(decodeValue(validReBatch({ targetItemsTotal: 29 }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(decodeValue(validReBatch({ targetAmountMinorTotal: 2999 }), CustodyReBatchViewSchema).ok).toBe(false);
    expect(
      decodeValue(
        validReBatch({ reBatchPhase: "Aborted", targetItemsTotal: 1, targetAmountMinorTotal: 0 }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({ reBatchPhase: "Aborted", targetItemsTotal: 0, targetAmountMinorTotal: 1 }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(validReBatch({ resolution: "ConfirmedAborted" }), CustodyReBatchViewSchema).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "Aborted",
          targetItemsTotal: 0,
          targetAmountMinorTotal: 0,
          resolution: "ConfirmedCompleted",
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validReBatch({
          reBatchPhase: "CommittingLineage",
          targetItemsTotal: 0,
          targetAmountMinorTotal: 0,
          resolution: "ConfirmedCompleted",
        }),
        CustodyReBatchViewSchema
      ).ok
    ).toBe(false);
  });

  it("validates EquipmentUnitRow UX-1 blank active IDs, zero activeItemCount, and Available cleanliness", () => {
    expect(decodeValue(validBusyUnit(), EquipmentUnitRowSchema).ok).toBe(true);
    expect(decodeValue(validBusyUnit({ activeWorkOrderId: "   " }), EquipmentUnitRowSchema).ok).toBe(false);
    expect(decodeValue(validBusyUnit({ activeLotId: "\t " }), EquipmentUnitRowSchema).ok).toBe(false);
    expect(decodeValue(validBusyUnit({ activeItemCount: 0 }), EquipmentUnitRowSchema).ok).toBe(false);

    const baseAvail = {
      equipmentId: "DEV-2",
      areaId: "AREA-01",
      executionState: "Idle",
      occupancyPhase: "Available",
      taskRunEpoch: 1,
      transitionEpoch: 1,
      heartbeatLost: false,
      verificationRequired: false,
      keepAliveAlert: false,
      pendingOutboxCount: 0,
      capabilities: ["Start"],
    };
    expect(decodeValue(baseAvail, EquipmentUnitRowSchema).ok).toBe(true);
    expect(decodeValue({ ...baseAvail, activeAreaBatchId: "EAB-1" }, EquipmentUnitRowSchema).ok).toBe(false);
    expect(decodeValue({ ...baseAvail, activeWorkOrderId: "WO-1" }, EquipmentUnitRowSchema).ok).toBe(false);
    expect(decodeValue({ ...baseAvail, activeLotId: "LOT-1" }, EquipmentUnitRowSchema).ok).toBe(false);
    expect(decodeValue({ ...baseAvail, activeItemCount: 10 }, EquipmentUnitRowSchema).ok).toBe(false);
  });

  it("enforces exact BigInt dual-cap bounds at 2^54 on CustodyPoolView & CustodyPartitionRow (Finding #3 / R-34)", () => {
    const twoPow54 = 18014398509481984;

    // Partition cap overflow at 2^54 (where 2^54 - 1 === 2^54 in IEEE-754 float) MUST fail closed
    expect(
      decodeValue(
        validPartition({
          maxTotalItems: twoPow54,
          occupiedItems: 1,
          reservedItems: twoPow54,
        }),
        CustodyPartitionRowSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPartition({
          maxBatchSlots: twoPow54,
          occupiedSlots: twoPow54,
          reservedSlots: 1,
        }),
        CustodyPartitionRowSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPartition({
          maxTotalItems: twoPow54,
          occupiedItems: twoPow54,
          reservedItems: 0,
        }),
        CustodyPartitionRowSchema
      ).ok
    ).toBe(true);

    // Pool global cap overflow at 2^54 MUST fail closed
    expect(
      decodeValue(
        validPool({
          maxTotalItems: twoPow54,
          occupiedItems: 1,
          reservedItems: twoPow54,
          partitions: [validPartition({ maxTotalItems: 100, occupiedItems: 1, reservedItems: 1 })],
        }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({
          maxBatchSlots: twoPow54,
          occupiedSlots: twoPow54,
          reservedSlots: 1,
          partitions: [validPartition({ maxBatchSlots: 10, occupiedSlots: 1, reservedSlots: 1 })],
        }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        validPool({
          maxTotalItems: twoPow54,
          occupiedItems: twoPow54,
          reservedItems: 0,
          partitions: [validPartition({ maxTotalItems: 100, occupiedItems: 20, reservedItems: 0 })],
        }),
        CustodyPoolViewSchema
      ).ok
    ).toBe(true);
  });

  it("fails closed when MonitorSnapshotResponse omits spatial fields or spatial filters/AreaQueuedBatchRow carry blank IDs (Finding #4 / R-38)", () => {
    const baseSnapshot = {
      snapshotSeq: 10,
      projectionPhase: "Running",
      dataSourceMode: "Live",
      workOrders: [],
      lots: [],
      controlPlane: {
        singletonId: "control-plane",
        systemGeneration: 1,
        workOrderGenerations: {},
        lotGenerations: {},
        areaGenerations: {},
        excludedAreas: [],
        maxIssuedExpiresAtMillis: {},
        issuedTokenAudits: [],
        breakpointRules: [],
        updatedAtMillis: 1700001000000,
        lastGlobalSeq: 10,
      },
      areas: [],
      violations: [],
      limit: 50,
      offset: 0,
      custodyPools: [],
      deliveryTransfers: [],
      custodyReBatches: [],
      spatialSummary: {
        equipmentQueuedItems: 0,
        equipmentActiveItems: 0,
        custodyPoolItems: 0,
        inTransitItems: 0,
        equipmentQueuedAmountMinor: 0,
        equipmentActiveAmountMinor: 0,
        custodyPoolAmountMinor: 0,
        inTransitAmountMinor: 0,
        i11Status: "PASS",
      },
    };
    expect(decodeValue(baseSnapshot, MonitorSnapshotResponseSchema).ok).toBe(true);

    // Omitting any of the 4 canonical Scala spatial fields MUST fail closed (never fabricate i11Status="PASS")
    const { spatialSummary: _s, ...noSpatial } = baseSnapshot;
    const { custodyPools: _p, ...noPools } = baseSnapshot;
    const { deliveryTransfers: _t, ...noTransfers } = baseSnapshot;
    const { custodyReBatches: _r, ...noReBatches } = baseSnapshot;
    expect(decodeValue(noSpatial, MonitorSnapshotResponseSchema).ok).toBe(false);
    expect(decodeValue(noPools, MonitorSnapshotResponseSchema).ok).toBe(false);
    expect(decodeValue(noTransfers, MonitorSnapshotResponseSchema).ok).toBe(false);
    expect(decodeValue(noReBatches, MonitorSnapshotResponseSchema).ok).toBe(false);

    // Blank whitespace query filters MUST fail closed (matching Scala parseOptionalStrictQuery)
    expect(
      decodeValue(
        {
          snapshotSeq: 10,
          projectionPhase: "Running",
          dataSourceMode: "Live",
          boundAreaFilter: "   ",
          custodyPools: [],
          spatialSummary: baseSnapshot.spatialSummary,
          limit: 50,
          offset: 0,
        },
        CustodyPoolsQueryResponseSchema
      ).ok
    ).toBe(false);
    expect(
      decodeValue(
        {
          snapshotSeq: 10,
          projectionPhase: "Running",
          dataSourceMode: "Live",
          workOrderFilter: "\t ",
          transfers: [],
          reBatches: [],
          limit: 50,
          offset: 0,
        },
        DeliveryTransfersQueryResponseSchema
      ).ok
    ).toBe(false);

    // AreaQueuedBatchRow MUST reject missing registeredAtMillis/amountMinor and whitespace-only IDs
    const validQueued = {
      processBatchId: "PB-1",
      workOrderId: "WO-1",
      lotId: "LOT-1",
      originalLotId: "LOT-1",
      itemCount: 10,
      byteSize: 256,
      registeredAtMillis: 1700001000000,
      amountMinor: 1000,
    };
    expect(decodeValue(validQueued, AreaQueuedBatchRowSchema).ok).toBe(true);
    const { registeredAtMillis: _reg, ...noReg } = validQueued;
    const { amountMinor: _amt, ...noAmt } = validQueued;
    expect(decodeValue(noReg, AreaQueuedBatchRowSchema).ok).toBe(false);
    expect(decodeValue(noAmt, AreaQueuedBatchRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validQueued, processBatchId: "  " }, AreaQueuedBatchRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validQueued, workOrderId: "\t" }, AreaQueuedBatchRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validQueued, lotId: " \n " }, AreaQueuedBatchRowSchema).ok).toBe(false);
    expect(decodeValue({ ...validQueued, originalLotId: "   " }, AreaQueuedBatchRowSchema).ok).toBe(false);
  });
});

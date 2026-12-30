import { z } from "zod";

/**
 * Single-source fail-closed primitive & branded identifier schemas shared by
 * `readSideSchemas.ts`, `custodySchemas.ts`, and `readSideApiSchemas.ts` (R-30 / R-34 / R-38).
 */

export const NonBlankStr = z
  .string()
  .min(1)
  .refine((v) => v.trim().length > 0, { message: "blank string forbidden" });

export const NonNegIntSchema = z.number().int().nonnegative();
export const PosIntSchema = z.number().int().positive();
export const IntSchema = z.number().int();

/**
 * Exact integer dual-cap check (`occupied + reserved <= maxCap`) using BigInt so
 * IEEE-754 integers above `2^53` (e.g., `2^54`) never suffer precision loss (R-34).
 */
export function isSumWithinCap(
  occupied: number,
  reserved: number,
  maxCap: number
): boolean {
  if (
    !Number.isInteger(occupied) ||
    !Number.isInteger(reserved) ||
    !Number.isInteger(maxCap)
  ) {
    return false;
  }
  return BigInt(occupied) + BigInt(reserved) <= BigInt(maxCap);
}

// --- Core Domain Branded Identifiers ---

export const WorkOrderIdSchema = NonBlankStr.brand<"WorkOrderId">();
export const OriginalLotIdSchema = NonBlankStr.brand<"OriginalLotId">();
export const LotIdSchema = NonBlankStr.brand<"LotId">();
export const NodeIdSchema = NonBlankStr.brand<"NodeId">();
export const AreaIdSchema = NonBlankStr.brand<"AreaId">();
export const EquipmentIdSchema = NonBlankStr.brand<"EquipmentId">();
export const ProcessBatchIdSchema = NonBlankStr.brand<"ProcessBatchId">();
export const EquipmentAreaBatchIdSchema = NonBlankStr.brand<"EquipmentAreaBatchId">();
export const ExecutionTokenIdSchema = NonBlankStr.brand<"ExecutionTokenId">();
export const HoldIdSchema = NonBlankStr.brand<"HoldId">();
export const BranchIdSchema = NonBlankStr.brand<"BranchId">();
export const ForkIdSchema = NonBlankStr.brand<"ForkId">();
export const BreakpointRuleIdSchema = NonBlankStr.brand<"BreakpointRuleId">();

export type WorkOrderId = z.infer<typeof WorkOrderIdSchema>;
export type OriginalLotId = z.infer<typeof OriginalLotIdSchema>;
export type LotId = z.infer<typeof LotIdSchema>;
export type NodeId = z.infer<typeof NodeIdSchema>;
export type AreaId = z.infer<typeof AreaIdSchema>;
export type EquipmentId = z.infer<typeof EquipmentIdSchema>;
export type ProcessBatchId = z.infer<typeof ProcessBatchIdSchema>;
export type EquipmentAreaBatchId = z.infer<typeof EquipmentAreaBatchIdSchema>;
export type ExecutionTokenId = z.infer<typeof ExecutionTokenIdSchema>;
export type HoldId = z.infer<typeof HoldIdSchema>;
export type BranchId = z.infer<typeof BranchIdSchema>;
export type ForkId = z.infer<typeof ForkIdSchema>;
export type BreakpointRuleId = z.infer<typeof BreakpointRuleIdSchema>;

// --- Custody Domain Branded Identifiers ---

export const CustodyPoolIdSchema = NonBlankStr.brand<"CustodyPoolId">();
export const CustodyPartitionIdSchema = NonBlankStr.brand<"CustodyPartitionId">();
export const CustodySlotIdSchema = NonBlankStr.brand<"CustodySlotId">();
export const CustodyReservationIdSchema = NonBlankStr.brand<"CustodyReservationId">();
export const CustodyEntryIdSchema = NonBlankStr.brand<"CustodyEntryId">();
export const ReBatchIdSchema = NonBlankStr.brand<"ReBatchId">();
export const TransferIdSchema = NonBlankStr.brand<"TransferId">();
export const CustodyLocationRefSchema = NonBlankStr.brand<"CustodyLocationRef">();
export const ConveyanceUnitIdSchema = NonBlankStr.brand<"ConveyanceUnitId">();

export type CustodyPoolId = z.infer<typeof CustodyPoolIdSchema>;
export type CustodyPartitionId = z.infer<typeof CustodyPartitionIdSchema>;
export type CustodySlotId = z.infer<typeof CustodySlotIdSchema>;
export type CustodyReservationId = z.infer<typeof CustodyReservationIdSchema>;
export type CustodyEntryId = z.infer<typeof CustodyEntryIdSchema>;
export type ReBatchId = z.infer<typeof ReBatchIdSchema>;
export type TransferId = z.infer<typeof TransferIdSchema>;
export type CustodyLocationRef = z.infer<typeof CustodyLocationRefSchema>;
export type ConveyanceUnitId = z.infer<typeof ConveyanceUnitIdSchema>;

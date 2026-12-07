//! go-file: pkg/util/plancodec/id.go
//!
//! The plan type names and their stable numeric IDs (the encoded and normalized plans use the
//! IDs; they must not change).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

/// TypeSel is the type of Selection.
pub const TypeSel: &str = "Selection";
/// TypeSet is the type of Set.
pub const TypeSet: &str = "Set";
/// TypeProj is the type of Projection.
pub const TypeProj: &str = "Projection";
/// TypeAgg is the type of Aggregation.
pub const TypeAgg: &str = "Aggregation";
/// TypeStreamAgg is the type of StreamAgg.
pub const TypeStreamAgg: &str = "StreamAgg";
/// TypeHashAgg is the type of HashAgg.
pub const TypeHashAgg: &str = "HashAgg";
/// TypeShow is the type of show.
pub const TypeShow: &str = "Show";
/// TypeJoin is the type of Join.
pub const TypeJoin: &str = "Join";
/// TypeUnion is the type of Union.
pub const TypeUnion: &str = "Union";
/// TypePartitionUnion is the type of PartitionUnion
pub const TypePartitionUnion: &str = "PartitionUnion";
/// TypeTableScan is the type of TableScan.
pub const TypeTableScan: &str = "TableScan";
/// TypeMemTableScan is the type of TableScan.
pub const TypeMemTableScan: &str = "MemTableScan";
/// TypeUnionScan is the type of UnionScan.
pub const TypeUnionScan: &str = "UnionScan";
/// TypeIdxScan is the type of IndexScan.
pub const TypeIdxScan: &str = "IndexScan";
/// TypeSort is the type of Sort.
pub const TypeSort: &str = "Sort";
/// TypeTopN is the type of TopN.
pub const TypeTopN: &str = "TopN";
/// TypeLimit is the type of Limit.
pub const TypeLimit: &str = "Limit";
/// TypeHashJoin is the type of hash join.
pub const TypeHashJoin: &str = "HashJoin";
/// TypeExchangeSender is the type of mpp exchanger sender.
pub const TypeExchangeSender: &str = "ExchangeSender";
/// TypeExchangeReceiver is the type of mpp exchanger receiver.
pub const TypeExchangeReceiver: &str = "ExchangeReceiver";
/// TypeExpand is the type of mpp expand source operator.
pub const TypeExpand: &str = "Expand";
/// TypeMergeJoin is the type of merge join.
pub const TypeMergeJoin: &str = "MergeJoin";
/// TypeIndexJoin is the type of index look up join.
pub const TypeIndexJoin: &str = "IndexJoin";
/// TypeIndexMergeJoin is the type of index look up merge join.
pub const TypeIndexMergeJoin: &str = "IndexMergeJoin";
/// TypeIndexHashJoin is the type of index nested loop hash join.
pub const TypeIndexHashJoin: &str = "IndexHashJoin";
/// TypeApply is the type of Apply.
pub const TypeApply: &str = "Apply";
/// TypeMaxOneRow is the type of MaxOneRow.
pub const TypeMaxOneRow: &str = "MaxOneRow";
/// TypeExists is the type of Exists.
pub const TypeExists: &str = "Exists";
/// TypeDual is the type of TableDual.
pub const TypeDual: &str = "TableDual";
/// TypeLock is the type of SelectLock.
pub const TypeLock: &str = "SelectLock";
/// TypeInsert is the type of Insert
pub const TypeInsert: &str = "Insert";
/// TypeUpdate is the type of Update.
pub const TypeUpdate: &str = "Update";
/// TypeDelete is the type of Delete.
pub const TypeDelete: &str = "Delete";
/// TypeIndexLookUp is the type of IndexLookUp.
pub const TypeIndexLookUp: &str = "IndexLookUp";
/// TypeLocalIndexLookUp is the type of LocalIndexLookUp.
pub const TypeLocalIndexLookUp: &str = "LocalIndexLookUp";
/// TypeTableReader is the type of TableReader.
pub const TypeTableReader: &str = "TableReader";
/// TypeIndexReader is the type of IndexReader.
pub const TypeIndexReader: &str = "IndexReader";
/// TypeWindow is the type of Window.
pub const TypeWindow: &str = "Window";
/// TypeShuffle is the type of Shuffle.
pub const TypeShuffle: &str = "Shuffle";
/// TypeShuffleReceiver is the type of Shuffle.
pub const TypeShuffleReceiver: &str = "ShuffleReceiver";
/// TypeTiKVSingleGather is the type of TiKVSingleGather.
pub const TypeTiKVSingleGather: &str = "TiKVSingleGather";
/// TypeIndexMerge is the type of IndexMergeReader
pub const TypeIndexMerge: &str = "IndexMerge";
/// TypePointGet is the type of PointGetPlan.
pub const TypePointGet: &str = "Point_Get";
/// TypeShowDDLJobs is the type of show ddl jobs.
pub const TypeShowDDLJobs: &str = "ShowDDLJobs";
/// TypeBatchPointGet is the type of BatchPointGetPlan.
pub const TypeBatchPointGet: &str = "Batch_Point_Get";
/// TypeClusterMemTableReader is the type of TableReader.
pub const TypeClusterMemTableReader: &str = "ClusterMemTableReader";
/// TypeDataSource is the type of DataSource.
pub const TypeDataSource: &str = "DataSource";
/// TypeLoadData is the type of LoadData.
pub const TypeLoadData: &str = "LoadData";
/// TypeTableSample is the type of TableSample.
pub const TypeTableSample: &str = "TableSample";
/// TypeTableFullScan is the type of TableFullScan.
pub const TypeTableFullScan: &str = "TableFullScan";
/// TypeTableRangeScan is the type of TableRangeScan.
pub const TypeTableRangeScan: &str = "TableRangeScan";
/// TypeTableRowIDScan is the type of TableRowIDScan.
pub const TypeTableRowIDScan: &str = "TableRowIDScan";
/// TypeIndexFullScan is the type of IndexFullScan.
pub const TypeIndexFullScan: &str = "IndexFullScan";
/// TypeIndexRangeScan is the type of IndexRangeScan.
pub const TypeIndexRangeScan: &str = "IndexRangeScan";
/// TypeCTETable is the type of TypeCTETable.
pub const TypeCTETable: &str = "CTETable";
/// TypeCTE is the type of CTEFullScan.
pub const TypeCTE: &str = "CTEFullScan";
/// TypeCTEDefinition is the type of CTE definition
pub const TypeCTEDefinition: &str = "CTE";
/// TypeForeignKeyCheck is the type of FKCheck
pub const TypeForeignKeyCheck: &str = "Foreign_Key_Check";
/// TypeForeignKeyCascade is the type of FKCascade
pub const TypeForeignKeyCascade: &str = "Foreign_Key_Cascade";
/// TypeImportInto is the type of ImportInto.
pub const TypeImportInto: &str = "ImportInto";
/// TypeSequence is the type of Sequence
pub const TypeSequence: &str = "Sequence";
/// TypeScalarSubQuery is the type of ScalarQuery
pub const TypeScalarSubQuery: &str = "ScalarSubQuery";

// plan id.
// Attention: for compatibility of encode/decode plan, The plan id shouldn't be changed.
const typeSelID: isize = 1;
const typeSetID: isize = 2;
const typeProjID: isize = 3;
const typeAggID: isize = 4;
const typeStreamAggID: isize = 5;
const typeHashAggID: isize = 6;
const typeShowID: isize = 7;
const typeJoinID: isize = 8;
const typeUnionID: isize = 9;
const typeTableScanID: isize = 10;
const typeMemTableScanID: isize = 11;
const typeUnionScanID: isize = 12;
const typeIdxScanID: isize = 13;
const typeSortID: isize = 14;
const typeTopNID: isize = 15;
const typeLimitID: isize = 16;
const typeHashJoinID: isize = 17;
const typeMergeJoinID: isize = 18;
const typeIndexJoinID: isize = 19;
const typeIndexMergeJoinID: isize = 20;
const typeIndexHashJoinID: isize = 21;
const typeApplyID: isize = 22;
const typeMaxOneRowID: isize = 23;
const typeExistsID: isize = 24;
const typeDualID: isize = 25;
const typeLockID: isize = 26;
const typeInsertID: isize = 27;
const typeUpdateID: isize = 28;
const typeDeleteID: isize = 29;
const typeIndexLookUpID: isize = 30;
const typeTableReaderID: isize = 31;
const typeIndexReaderID: isize = 32;
const typeWindowID: isize = 33;
const typeTiKVSingleGatherID: isize = 34;
const typeIndexMergeID: isize = 35;
const typePointGet: isize = 36;
const typeShowDDLJobs: isize = 37;
const typeBatchPointGet: isize = 38;
const typeClusterMemTableReader: isize = 39;
const typeDataSourceID: isize = 40;
const typeLoadDataID: isize = 41;
const typeTableSampleID: isize = 42;
const typeTableFullScanID: isize = 43;
const typeTableRangeScanID: isize = 44;
const typeTableRowIDScanID: isize = 45;
const typeIndexFullScanID: isize = 46;
const typeIndexRangeScanID: isize = 47;
const typeExchangeReceiverID: isize = 48;
const typeExchangeSenderID: isize = 49;
const typeCTEID: isize = 50;
const typeCTEDefinitionID: isize = 51;
const typeCTETableID: isize = 52;
const typePartitionUnionID: isize = 53;
const typeShuffleID: isize = 54;
const typeShuffleReceiverID: isize = 55;
const typeForeignKeyCheck: isize = 56;
const typeForeignKeyCascade: isize = 57;
const typeExpandID: isize = 58;
const typeImportIntoID: isize = 59;
pub const TypeScalarSubQueryID: isize = 60;
const typeLocalIndexLookUpID: isize = 61;

/// TypeStringToPhysicalID converts the plan type string to plan id.
// go: TypeStringToPhysicalID L1 [M-INT]
pub fn type_string_to_physical_id(tp: &str) -> isize {
    match tp {
        TypeSel => typeSelID,
        TypeSet => typeSetID,
        TypeProj => typeProjID,
        TypeAgg => typeAggID,
        TypeStreamAgg => typeStreamAggID,
        TypeHashAgg => typeHashAggID,
        TypeShow => typeShowID,
        TypeJoin => typeJoinID,
        TypeUnion => typeUnionID,
        TypePartitionUnion => typePartitionUnionID,
        TypeTableScan => typeTableScanID,
        TypeMemTableScan => typeMemTableScanID,
        TypeUnionScan => typeUnionScanID,
        TypeIdxScan => typeIdxScanID,
        TypeSort => typeSortID,
        TypeTopN => typeTopNID,
        TypeLimit => typeLimitID,
        TypeHashJoin => typeHashJoinID,
        TypeMergeJoin => typeMergeJoinID,
        TypeIndexJoin => typeIndexJoinID,
        TypeIndexMergeJoin => typeIndexMergeJoinID,
        TypeIndexHashJoin => typeIndexHashJoinID,
        TypeApply => typeApplyID,
        TypeMaxOneRow => typeMaxOneRowID,
        TypeExists => typeExistsID,
        TypeDual => typeDualID,
        TypeLock => typeLockID,
        TypeInsert => typeInsertID,
        TypeUpdate => typeUpdateID,
        TypeDelete => typeDeleteID,
        TypeIndexLookUp => typeIndexLookUpID,
        TypeLocalIndexLookUp => typeLocalIndexLookUpID,
        TypeTableReader => typeTableReaderID,
        TypeIndexReader => typeIndexReaderID,
        TypeWindow => typeWindowID,
        TypeShuffle => typeShuffleID,
        TypeShuffleReceiver => typeShuffleReceiverID,
        TypeTiKVSingleGather => typeTiKVSingleGatherID,
        TypeIndexMerge => typeIndexMergeID,
        TypePointGet => typePointGet,
        TypeShowDDLJobs => typeShowDDLJobs,
        TypeBatchPointGet => typeBatchPointGet,
        TypeClusterMemTableReader => typeClusterMemTableReader,
        TypeDataSource => typeDataSourceID,
        TypeLoadData => typeLoadDataID,
        TypeTableSample => typeTableSampleID,
        TypeTableFullScan => typeTableFullScanID,
        TypeTableRangeScan => typeTableRangeScanID,
        TypeTableRowIDScan => typeTableRowIDScanID,
        TypeIndexFullScan => typeIndexFullScanID,
        TypeIndexRangeScan => typeIndexRangeScanID,
        TypeExchangeReceiver => typeExchangeReceiverID,
        TypeExchangeSender => typeExchangeSenderID,
        TypeCTE => typeCTEID,
        TypeCTEDefinition => typeCTEDefinitionID,
        TypeCTETable => typeCTETableID,
        TypeForeignKeyCheck => typeForeignKeyCheck,
        TypeForeignKeyCascade => typeForeignKeyCascade,
        TypeExpand => typeExpandID,
        TypeImportInto => typeImportIntoID,
        TypeScalarSubQuery => TypeScalarSubQueryID,
        // Should never reach here.
        _ => 0,
    }
}

/// PhysicalIDToTypeString converts the plan id to plan type string.
// go: PhysicalIDToTypeString L1 [M-INT]
pub fn physical_id_to_type_string(id: isize) -> String {
    match id {
        typeSelID => TypeSel.to_owned(),
        typeSetID => TypeSet.to_owned(),
        typeProjID => TypeProj.to_owned(),
        typeAggID => TypeAgg.to_owned(),
        typeStreamAggID => TypeStreamAgg.to_owned(),
        typeHashAggID => TypeHashAgg.to_owned(),
        typeShowID => TypeShow.to_owned(),
        typeJoinID => TypeJoin.to_owned(),
        typeUnionID => TypeUnion.to_owned(),
        typePartitionUnionID => TypePartitionUnion.to_owned(),
        typeTableScanID => TypeTableScan.to_owned(),
        typeMemTableScanID => TypeMemTableScan.to_owned(),
        typeUnionScanID => TypeUnionScan.to_owned(),
        typeIdxScanID => TypeIdxScan.to_owned(),
        typeSortID => TypeSort.to_owned(),
        typeTopNID => TypeTopN.to_owned(),
        typeLimitID => TypeLimit.to_owned(),
        typeHashJoinID => TypeHashJoin.to_owned(),
        typeMergeJoinID => TypeMergeJoin.to_owned(),
        typeIndexJoinID => TypeIndexJoin.to_owned(),
        typeIndexMergeJoinID => TypeIndexMergeJoin.to_owned(),
        typeIndexHashJoinID => TypeIndexHashJoin.to_owned(),
        typeApplyID => TypeApply.to_owned(),
        typeMaxOneRowID => TypeMaxOneRow.to_owned(),
        typeExistsID => TypeExists.to_owned(),
        typeDualID => TypeDual.to_owned(),
        typeLockID => TypeLock.to_owned(),
        typeInsertID => TypeInsert.to_owned(),
        typeUpdateID => TypeUpdate.to_owned(),
        typeDeleteID => TypeDelete.to_owned(),
        typeIndexLookUpID => TypeIndexLookUp.to_owned(),
        typeLocalIndexLookUpID => TypeLocalIndexLookUp.to_owned(),
        typeTableReaderID => TypeTableReader.to_owned(),
        typeIndexReaderID => TypeIndexReader.to_owned(),
        typeWindowID => TypeWindow.to_owned(),
        typeShuffleID => TypeShuffle.to_owned(),
        typeShuffleReceiverID => TypeShuffleReceiver.to_owned(),
        typeTiKVSingleGatherID => TypeTiKVSingleGather.to_owned(),
        typeIndexMergeID => TypeIndexMerge.to_owned(),
        typePointGet => TypePointGet.to_owned(),
        typeShowDDLJobs => TypeShowDDLJobs.to_owned(),
        typeBatchPointGet => TypeBatchPointGet.to_owned(),
        typeClusterMemTableReader => TypeClusterMemTableReader.to_owned(),
        typeDataSourceID => TypeDataSource.to_owned(),
        typeLoadDataID => TypeLoadData.to_owned(),
        typeTableSampleID => TypeTableSample.to_owned(),
        typeTableFullScanID => TypeTableFullScan.to_owned(),
        typeTableRangeScanID => TypeTableRangeScan.to_owned(),
        typeTableRowIDScanID => TypeTableRowIDScan.to_owned(),
        typeIndexFullScanID => TypeIndexFullScan.to_owned(),
        typeIndexRangeScanID => TypeIndexRangeScan.to_owned(),
        typeExchangeReceiverID => TypeExchangeReceiver.to_owned(),
        typeExchangeSenderID => TypeExchangeSender.to_owned(),
        typeCTEID => TypeCTE.to_owned(),
        typeCTEDefinitionID => TypeCTEDefinition.to_owned(),
        typeCTETableID => TypeCTETable.to_owned(),
        typeForeignKeyCheck => TypeForeignKeyCheck.to_owned(),
        typeForeignKeyCascade => TypeForeignKeyCascade.to_owned(),
        typeExpandID => TypeExpand.to_owned(),
        typeImportIntoID => TypeImportInto.to_owned(),
        TypeScalarSubQueryID => TypeScalarSubQuery.to_owned(),
        // Should never reach here.
        _ => format!("UnknownPlanID{id}"),
    }
}

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{DataContentType, DataFile, Operation};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
use crate::transaction::snapshot::validate_files_not_live;
use crate::transaction::{ActionCommit, TransactionAction};
use crate::{Error, ErrorKind};

/// Adds data files and removes listed data files by path.
///
/// The operation is `Overwrite` when files are both added and removed, otherwise `Delete` or
/// `Append`. There is no row-filter mode, and files committed concurrently are not checked.
#[derive(Clone)]
pub struct OverwriteAction {
    check_duplicate: bool,
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    added_data_files: Vec<DataFile>,
    added_paths: HashSet<String>,
    deleted_data_files: Vec<DataFile>,
    removed_delete_files: Vec<DataFile>,
}

impl OverwriteAction {
    pub(crate) fn new() -> Self {
        Self {
            check_duplicate: true,
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            added_data_files: vec![],
            added_paths: HashSet::new(),
            deleted_data_files: vec![],
            removed_delete_files: vec![],
        }
    }

    /// Set whether to reject added paths already live in the table (enabled by default).
    pub fn with_check_duplicate(mut self, v: bool) -> Self {
        self.check_duplicate = v;
        self
    }

    /// Add data files to the snapshot. Duplicate paths keep the first occurrence.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        for data_file in data_files {
            if self.added_paths.insert(data_file.file_path.clone()) {
                self.added_data_files.push(data_file);
            }
        }
        self
    }

    /// Specify data files to be removed from the table in this overwrite.
    ///
    /// Files are matched by path against the current snapshot's live data files, and the
    /// summary counts the committed entries' metrics.
    ///
    /// # Errors
    ///
    /// The commit fails with [`crate::ErrorKind::DataInvalid`] for non-data files, for
    /// paths this overwrite also adds and for paths that are not live in the current snapshot.
    pub fn delete_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.deleted_data_files.extend(data_files);
        self
    }

    /// Specify delete files (position deletes, equality deletes or deletion vectors) to be
    /// removed from the table in this overwrite.
    ///
    /// Removing a delete file brings back every row it still deletes, and this action does not
    /// check for that: the caller names only delete files that apply to no data file that stays
    /// in the table. Deletion vectors of the files given to [`Self::delete_data_files`] are
    /// removed without being named.
    ///
    /// # Errors
    ///
    /// The commit fails with [`crate::ErrorKind::DataInvalid`] for data files and for delete
    /// files that are not live in the current snapshot, and with
    /// [`crate::ErrorKind::PreconditionFailed`] if the overwrite adds and deletes no data file.
    pub fn remove_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_delete_files.extend(delete_files);
        self
    }

    /// Set commit UUID for the snapshot.
    ///
    /// The UUID names the metadata files this action writes, so it must be
    /// unique to one execution of one action. Two actions or transactions
    /// that reuse a UUID write to the same paths, and when one of them fails
    /// the cleanup of its files deletes the other's.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.added_data_files.is_empty() && self.deleted_data_files.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added or deleted data files found",
            ));
        }
        if let Some(data_file) = self
            .added_data_files
            .iter()
            .chain(&self.deleted_data_files)
            .find(|f| f.content_type() != DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only data content type is allowed for overwrite, got {:?} for {}",
                data_file.content_type(),
                data_file.file_path()
            ));
        }
        if let Some(data_file) = self
            .removed_delete_files
            .iter()
            .find(|f| f.content_type() == DataContentType::Data)
        {
            return Err(invalid_data!(
                "Only delete files can be removed as delete files, got a data file: {}",
                data_file.file_path()
            ));
        }
        if let Some(data_file) = self
            .deleted_data_files
            .iter()
            .find(|f| self.added_paths.contains(f.file_path()))
        {
            return Err(invalid_data!(
                "Cannot delete and add the same path in one overwrite: {}",
                data_file.file_path()
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl TransactionAction for OverwriteAction {
    type State = MergingSnapshotProducer;

    fn new_state(&self) -> MergingSnapshotProducer {
        let operation = match (
            self.added_data_files.is_empty(),
            self.deleted_data_files.is_empty(),
        ) {
            (true, false) => Operation::Delete,
            (false, true) => Operation::Append,
            _ => Operation::Overwrite,
        };
        MergingSnapshotProducer::new(
            MergingIntent::builder()
                .commit_uuid(self.commit_uuid.unwrap_or_else(Uuid::now_v7))
                .operation(operation)
                .snapshot_properties(self.snapshot_properties.clone())
                .added_data_files(self.added_data_files.clone())
                .removed_data_files(self.deleted_data_files.clone())
                .removed_delete_files(self.removed_delete_files.clone())
                .fail_missing_delete_paths(true)
                .build(),
        )
    }

    async fn commit(
        &self,
        state: &mut MergingSnapshotProducer,
        table: &Table,
    ) -> Result<ActionCommit> {
        self.validate()?;
        if self.check_duplicate {
            validate_files_not_live(table, &self.added_data_files).await?;
        }
        state.apply(table).await
    }

    async fn cleanup(self, state: MergingSnapshotProducer, table: &Table, status: CommitStatus) {
        state.cleanup(table, status).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use bytes::Bytes;
    use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
    use parquet::file::metadata::ParquetMetaDataReader;

    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{
        DataContentType, DataFile, Literal, ManifestContentType, ManifestList, ManifestStatus,
        Operation, Struct,
    };
    use crate::table::Table;
    use crate::test_utils::{append_to, commit_with_fresh_state, data_file};
    use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
    use crate::transaction::tests::{make_v2_minimal_table, make_v3_minimal_table_in_catalog};
    use crate::transaction::{ApplyTransactionAction, Transaction};
    use crate::writer::file_writer::ParquetWriter;
    use crate::{Catalog, ErrorKind};

    async fn current_manifest_entries(table: &Table) -> Vec<(ManifestStatus, String)> {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();

        let mut entries = vec![];
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                entries.push((entry.status(), entry.file_path().to_string()));
            }
        }
        entries.sort_by(|a, b| a.1.cmp(&b.1));
        entries
    }

    async fn append(catalog: &impl Catalog, table: &Table, files: Vec<DataFile>) -> Table {
        let tx = Transaction::new(table);
        let action = tx.fast_append().add_data_files(files);
        action.apply(tx).unwrap().commit(catalog).await.unwrap()
    }

    #[tokio::test]
    async fn test_partial_overwrite_then_delete() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        let file_b = data_file(&table, "test/b.parquet", 1);
        let table = append(&catalog, &table, vec![file_a.clone(), file_b.clone()]).await;

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file(&table, "test/c.parquet", 1)])
            .delete_data_files(vec![file_a]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary["added-data-files"], "1");
        assert_eq!(summary["deleted-data-files"], "1");
        assert_eq!(summary["deleted-records"], "1");
        assert_eq!(summary["total-data-files"], "2");
        assert_eq!(summary["total-records"], "2");
        assert_eq!(current_manifest_entries(&table).await, [
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Existing, "test/b.parquet".to_string()),
            (ManifestStatus::Added, "test/c.parquet".to_string()),
        ]);

        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_b]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Delete);
        assert_eq!(
            snapshot.summary().additional_properties["total-data-files"],
            "1"
        );

        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files(vec![data_file(&table, "test/d.parquet", 1)]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Append);
    }

    #[tokio::test]
    async fn test_empty_overwrite_action() {
        let table = make_v2_minimal_table();
        let action = Transaction::new(&table).overwrite();
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn test_overwrite_rejects_deleting_a_file_the_table_does_not_have() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        let table = append(&catalog, &table, vec![file_a.clone()]).await;

        let action = Transaction::new(&table).overwrite().delete_data_files(vec![
            file_a,
            data_file(&table, "test/never-committed.parquet", 1),
        ]);
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(
            err.message().contains("test/never-committed.parquet"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_overwrite_rejects_readding_a_live_path() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file = data_file(&table, "test/a.parquet", 1);
        let table = append(&catalog, &table, vec![file.clone()]).await;

        let add = Transaction::new(&table)
            .overwrite()
            .add_data_files([file.clone()]);
        let delete_and_add = add
            .clone()
            .with_check_duplicate(false)
            .delete_data_files([file]);
        for action in [add, delete_and_add] {
            let err = commit_with_fresh_state(action, &table).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("test/a.parquet"), "{err}");
        }
    }

    #[tokio::test]
    async fn test_overwrite_deletes_every_live_copy_of_a_path() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file_a = data_file(&table, "test/a.parquet", 1);
        for _ in 0..2 {
            let tx = Transaction::new(&table);
            let action = tx
                .fast_append()
                .with_check_duplicate(false)
                .add_data_files(vec![file_a.clone()]);
            table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
        }

        let tx = Transaction::new(&table);
        let action = tx.overwrite().delete_data_files(vec![file_a]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let summary = table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.additional_properties["deleted-data-files"], "2");
        assert_eq!(summary.additional_properties["total-data-files"], "0");
        assert_eq!(current_manifest_entries(&table).await, [
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
        ]);
    }

    #[tokio::test]
    async fn test_overwrite_rejects_non_data_deletions() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        for content in [
            DataContentType::PositionDeletes,
            DataContentType::EqualityDeletes,
        ] {
            let file = DataFile {
                content,
                ..data_file(&table, "test/deletes.parquet", 1)
            };
            let action = Transaction::new(&table)
                .overwrite()
                .delete_data_files(vec![file]);
            let err = commit_with_fresh_state(action, &table).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::DataInvalid);
            assert!(err.message().contains("Only data content type is allowed"));
        }
    }

    #[tokio::test]
    async fn test_overwrite_preserves_delete_manifests_and_rejects_their_paths() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let deletes = DataFile {
            content: DataContentType::PositionDeletes,
            ..data_file(&table, "test/deletes.parquet", 1)
        };
        let mut producer = MergingSnapshotProducer::new(
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .added_delete_files(vec![deletes])
                .build(),
        );
        let updates = producer.apply(&table).await.unwrap().take_updates();
        let table = Transaction::update_table_metadata(table, &updates).unwrap();

        let action = Transaction::new(&table)
            .overwrite()
            .delete_data_files([data_file(&table, "test/deletes.parquet", 1)]);
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/deletes.parquet"), "{err}");

        let delete_manifest = |list: &ManifestList| {
            list.entries()
                .iter()
                .find(|m| m.content == ManifestContentType::Deletes)
                .unwrap()
                .clone()
        };
        let snapshot = table.metadata().current_snapshot().unwrap();
        let original = delete_manifest(&table.manifest_list_reader(snapshot).load().await.unwrap());
        let action = Transaction::new(&table)
            .overwrite()
            .delete_data_files([data_file(&table, "test/a.parquet", 1)]);
        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();
        let table = Transaction::update_table_metadata(table, &updates).unwrap();
        let snapshot = table.metadata().current_snapshot().unwrap();
        let preserved =
            delete_manifest(&table.manifest_list_reader(snapshot).load().await.unwrap());
        assert_eq!(preserved, original);
    }

    #[tokio::test]
    async fn test_overwrite_removes_the_named_delete_files() {
        let base = make_v2_minimal_table();
        let table = append_to(&base, vec![data_file(&base, "test/a.parquet", 1)]).await;
        let delete = |content, path| DataFile {
            content,
            equality_ids: (content == DataContentType::EqualityDeletes).then(|| vec![1]),
            ..data_file(&base, path, 1)
        };
        let position = delete(DataContentType::PositionDeletes, "test/pos.parquet");
        let equality = delete(DataContentType::EqualityDeletes, "test/eq.parquet");
        let kept = delete(DataContentType::PositionDeletes, "test/kept.parquet");
        let mut producer = MergingSnapshotProducer::new(
            MergingIntent::builder()
                .operation(Operation::Overwrite)
                .added_delete_files(vec![position.clone(), equality.clone(), kept])
                .build(),
        );
        let updates = producer.apply(&table).await.unwrap().take_updates();
        let table = Transaction::update_table_metadata(table, &updates).unwrap();

        let rewrite = || {
            Transaction::new(&table)
                .overwrite()
                .add_data_files([data_file(&table, "test/b.parquet", 1)])
                .delete_data_files([data_file(&table, "test/a.parquet", 1)])
        };
        let updates = commit_with_fresh_state(
            rewrite().remove_delete_files([position.clone(), equality]),
            &table,
        )
        .await
        .unwrap()
        .take_updates();
        let after = Transaction::update_table_metadata(table.clone(), &updates).unwrap();
        let snapshot = after.metadata().current_snapshot().unwrap();
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(summary["removed-delete-files"], "2");
        assert_eq!(summary["total-delete-files"], "1");
        assert_eq!(summary["total-data-files"], "1");
        assert_eq!(current_manifest_entries(&after).await, [
            (ManifestStatus::Deleted, "test/a.parquet".to_string()),
            (ManifestStatus::Added, "test/b.parquet".to_string()),
            (ManifestStatus::Deleted, "test/eq.parquet".to_string()),
            (ManifestStatus::Existing, "test/kept.parquet".to_string()),
            (ManifestStatus::Deleted, "test/pos.parquet".to_string()),
        ]);

        // A data file, a delete file the table does not have, and a removal on its own.
        let gone = delete(DataContentType::PositionDeletes, "test/gone.parquet");
        for (action, kind, path) in [
            (
                rewrite().remove_delete_files([data_file(&table, "test/a.parquet", 1)]),
                ErrorKind::DataInvalid,
                "test/a.parquet",
            ),
            (
                rewrite().remove_delete_files([gone]),
                ErrorKind::DataInvalid,
                "test/gone.parquet",
            ),
            (
                Transaction::new(&table)
                    .overwrite()
                    .remove_delete_files([position]),
                ErrorKind::PreconditionFailed,
                "",
            ),
        ] {
            let err = commit_with_fresh_state(action, &table).await.err().unwrap();
            assert_eq!(err.kind(), kind, "{err}");
            assert!(err.message().contains(path), "{err}");
        }
    }

    /// Parquet bytes with the table's three long columns (field ids 1, 2 and 3), `x` constant.
    fn parquet_bytes(y: &[i64]) -> Bytes {
        let field = |name: &str, id: i32| {
            Field::new(name, DataType::Int64, false).with_metadata(std::collections::HashMap::from(
                [(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string())],
            ))
        };
        let schema = Arc::new(ArrowSchema::new(vec![
            field("x", 1),
            field("y", 2),
            field("z", 3),
        ]));
        let n = y.len();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![300; n])),
            Arc::new(Int64Array::from(y.to_vec())),
            Arc::new(Int64Array::from(vec![7; n])),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut out = vec![];
        let mut writer = ArrowWriter::try_new(&mut out, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(out)
    }

    /// What a committer does with a staged file's receipt: the path and the length come from
    /// the receipt, the stats from the footer, the partition value from the staged output.
    fn receipt_data_file(table: &Table, path: &str, bytes: &Bytes) -> DataFile {
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(bytes)
            .unwrap();
        ParquetWriter::data_file_builder_from_footer(
            table.metadata().current_schema().clone(),
            Arc::new(footer),
            bytes.len() as u64,
            path.to_string(),
            Struct::from_iter([Some(Literal::long(300))]),
            table.metadata().default_partition_spec_id(),
        )
        .unwrap()
        .build()
        .unwrap()
    }

    #[tokio::test]
    async fn test_overwrite_commits_a_data_file_built_from_a_receipt() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let old = data_file(&table, "test/old.parquet", 1);
        let table = append(&catalog, &table, vec![old.clone()]).await;

        let bytes = parquet_bytes(&[5, 9, 6]);
        let file = receipt_data_file(&table, "test/staged.parquet", &bytes);
        assert_eq!(file.record_count(), 3);
        assert_eq!(file.file_size_in_bytes(), bytes.len() as u64);
        assert_eq!(file.value_counts()[&2], 3);
        assert_eq!(file.lower_bounds()[&2], crate::spec::Datum::long(5));
        assert_eq!(file.upper_bounds()[&2], crate::spec::Datum::long(9));
        assert_eq!(file.lower_bounds()[&1], crate::spec::Datum::long(300));

        // Nothing exists at the path: the action must not read the data.
        let tx = Transaction::new(&table);
        let action = tx
            .overwrite()
            .add_data_files([file])
            .delete_data_files([old]);
        let table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();

        let snapshot = table.metadata().current_snapshot().unwrap();
        let summary = &snapshot.summary().additional_properties;
        assert_eq!(snapshot.summary().operation, Operation::Overwrite);
        assert_eq!(summary["added-records"], "3");
        assert_eq!(summary["added-files-size"], bytes.len().to_string());
        assert_eq!(summary["total-records"], "3");

        let manifest_list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut found = false;
        for manifest_file in manifest_list.entries() {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            for entry in manifest.entries() {
                if entry.file_path() == "test/staged.parquet" {
                    found = true;
                    assert_eq!(entry.status(), ManifestStatus::Added);
                    let f = entry.data_file();
                    assert_eq!(
                        f.partition(),
                        &Struct::from_iter([Some(Literal::long(300))])
                    );
                    assert_eq!(f.lower_bounds()[&2], crate::spec::Datum::long(5));
                    assert_eq!(f.upper_bounds()[&2], crate::spec::Datum::long(9));
                    assert_eq!(f.record_count(), 3);
                }
            }
        }
        assert!(found);
    }

    #[tokio::test]
    async fn test_overwrite_trusts_the_receipt_and_does_not_check_the_file() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let spec_id = table.metadata().default_partition_spec_id();

        // A wrong length and a path with no file: the commit records what it is told. Checking
        // the receipt against the staged file is the committer's job, before it builds this.
        let bytes = parquet_bytes(&[1, 2]);
        let file = DataFile {
            file_size_in_bytes: 1,
            ..receipt_data_file(&table, "test/missing.parquet", &bytes)
        };
        let tx = Transaction::new(&table);
        let table = tx
            .overwrite()
            .add_data_files([file])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        let summary = &table.metadata().current_snapshot().unwrap().summary();
        assert_eq!(summary.additional_properties["added-files-size"], "1");
        assert_eq!(summary.additional_properties["added-records"], "2");

        // A footer decoded against a schema that shares no field id with the table yields a
        // file without bounds, which still commits: schema agreement is not checked here either.
        let other = Arc::new(
            crate::spec::Schema::builder()
                .with_fields(vec![
                    crate::spec::NestedField::required(
                        90,
                        "other",
                        crate::spec::Type::Primitive(crate::spec::PrimitiveType::Long),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .unwrap();
        let no_stats = ParquetWriter::data_file_builder_from_footer(
            other,
            Arc::new(footer),
            bytes.len() as u64,
            "test/other-schema.parquet".to_string(),
            Struct::from_iter([Some(Literal::long(300))]),
            spec_id,
        )
        .unwrap()
        .build()
        .unwrap();
        assert!(no_stats.lower_bounds().is_empty());
        let tx = Transaction::new(&table);
        tx.overwrite()
            .add_data_files([no_stats])
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_overwrite_rejects_deleting_a_path_it_adds_in_the_same_commit() {
        let catalog = new_memory_catalog().await;
        let table = make_v3_minimal_table_in_catalog(&catalog).await;
        let file = data_file(&table, "test/new.parquet", 1);

        // One overwrite cannot both add and delete a path; nothing is committed.
        let action = Transaction::new(&table)
            .overwrite()
            .add_data_files([file.clone()])
            .delete_data_files([file]);
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::DataInvalid);
        assert!(err.message().contains("test/new.parquet"), "{err}");
        let reloaded = catalog.load_table(table.identifier()).await.unwrap();
        assert!(reloaded.metadata().current_snapshot().is_none());
    }
}

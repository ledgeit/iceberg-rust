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

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::{Error, ErrorKind, Result};
use crate::io::object_cache::ManifestKey;
use crate::spec::{DataFile, FormatVersion, Manifest, ManifestFile, Operation, SchemaId};
use crate::table::Table;
use crate::transaction::action::CommitStatus;
use crate::transaction::snapshot::{
    AttemptContext, OwnedArtifacts, SnapshotCommitInput, current_manifests, generate_snapshot_id,
    manifest_list_path, new_manifest_writer, write_snapshot_commit,
};
use crate::transaction::{ActionCommit, TransactionAction};

/// Iceberg's default `commit.manifest.target-size-bytes`.
const DEFAULT_TARGET_SIZE_BYTES: u64 = 8 * 1024 * 1024;

const CREATED: &str = "manifests-created";
const KEPT: &str = "manifests-kept";
const REPLACED: &str = "manifests-replaced";
const PROCESSED: &str = "entries-processed";

/// Merges small manifests into fewer larger ones.
///
/// The live data and delete files, their sequence numbers and their row ids stay exactly as they
/// are; only the manifests that list them change. Manifests are merged within one content type,
/// partition spec and schema. Entries of removed files are not carried over.
///
/// Each attempt plans from the table it commits to, so a commit made meanwhile is never undone.
#[derive(Clone)]
pub struct RewriteManifestsAction {
    commit_uuid: Option<Uuid>,
    snapshot_properties: HashMap<String, String>,
    target_size_bytes: u64,
}

impl RewriteManifestsAction {
    pub(crate) fn new() -> Self {
        Self {
            commit_uuid: None,
            snapshot_properties: HashMap::new(),
            target_size_bytes: DEFAULT_TARGET_SIZE_BYTES,
        }
    }

    /// The size a merged manifest may reach, 8 MiB by default. Manifests of at least this size
    /// are left alone.
    pub fn with_target_size_bytes(mut self, bytes: u64) -> Self {
        self.target_size_bytes = bytes;
        self
    }

    /// Set commit UUID for the snapshot.
    ///
    /// The UUID names the metadata files this action writes, so it must be
    /// unique to one execution of one action.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    /// The groups of manifests this action would try to merge into one each, from the manifest
    /// list alone. Empty when there is nothing to do, and then the commit fails.
    ///
    /// A group whose manifests were written under different schemas is merged per schema, so a
    /// plan that is not empty may still, rarely, find nothing to merge.
    pub async fn plan(&self, table: &Table) -> Result<Vec<Vec<ManifestFile>>> {
        Ok(self.groups(&current_manifests(table).await?))
    }

    fn groups(&self, manifests: &[ManifestFile]) -> Vec<Vec<ManifestFile>> {
        // BTreeMap keeps the merged manifests in a deterministic order.
        let mut kinds: BTreeMap<(i32, i32), Vec<Vec<ManifestFile>>> = BTreeMap::new();
        let mut sizes: HashMap<(i32, i32), u64> = HashMap::new();
        for m in manifests {
            let size = u64::try_from(m.manifest_length).unwrap_or(0);
            if size >= self.target_size_bytes {
                continue;
            }
            let kind = (m.content as i32, m.partition_spec_id);
            let groups = kinds.entry(kind).or_default();
            let filled = sizes.entry(kind).or_default();
            match groups.last_mut() {
                Some(group) if filled.saturating_add(size) <= self.target_size_bytes => {
                    group.push(m.clone());
                    *filled += size;
                }
                _ => {
                    groups.push(vec![m.clone()]);
                    *filled = size;
                }
            }
        }
        kinds
            .into_values()
            .flatten()
            .filter(|group| group.len() > 1)
            .collect()
    }
}

/// Retry-persistent state of one rewrite.
pub(crate) struct RewriteManifestsState {
    commit_uuid: Uuid,
    snapshot_id: Option<i64>,
    attempt: u64,
    manifest_counter: u64,
    /// Merged manifests of earlier attempts by what they were merged from, and the format version
    /// they were written under: a retry reuses those whose sources did not change.
    merged: HashMap<Vec<ManifestKey>, ManifestFile>,
    format_version: Option<FormatVersion>,
    owned_artifacts: OwnedArtifacts,
}

/// Writes the live entries of `sources`, which share content type, spec and schema, as one
/// manifest.
async fn merge(
    ctx: &mut AttemptContext<'_>,
    sources: &[(ManifestFile, Arc<Manifest>)],
) -> Result<ManifestFile> {
    let (file, first) = &sources[0];
    let path = ctx.next_manifest_path()?;
    let metadata = first.metadata();
    let mut writer = new_manifest_writer(
        ctx.table,
        path,
        ctx.snapshot_id,
        file.content,
        metadata.schema().clone(),
        metadata.partition_spec().clone().into(),
    )?;
    for (_, manifest) in sources {
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            writer.add_existing_entry((**entry).clone())?;
        }
    }
    writer.write_manifest_file().await
}

#[async_trait]
impl TransactionAction for RewriteManifestsAction {
    type State = RewriteManifestsState;

    fn new_state(&self) -> RewriteManifestsState {
        RewriteManifestsState {
            commit_uuid: self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            snapshot_id: None,
            attempt: 0,
            manifest_counter: 0,
            merged: HashMap::new(),
            format_version: None,
            owned_artifacts: OwnedArtifacts::default(),
        }
    }

    async fn commit(
        &self,
        state: &mut RewriteManifestsState,
        table: &Table,
    ) -> Result<ActionCommit> {
        let snapshot_id = *state
            .snapshot_id
            .get_or_insert_with(|| generate_snapshot_id(table));
        let format_version = table.metadata().format_version();
        if state.format_version != Some(format_version) {
            state.merged.clear();
            state.format_version = Some(format_version);
        }
        let mut ctx = AttemptContext {
            table,
            snapshot_id,
            commit_uuid: state.commit_uuid,
            manifest_counter: &mut state.manifest_counter,
            owned_artifacts: &mut state.owned_artifacts,
        };

        let current = current_manifests(table).await?;
        let mut replaced: HashMap<String, Option<ManifestFile>> = HashMap::new();
        let mut entries = 0u64;
        let mut created = 0u64;
        for group in self.groups(&current) {
            let mut by_schema: BTreeMap<SchemaId, Vec<(ManifestFile, Arc<Manifest>)>> =
                BTreeMap::new();
            for file in group {
                let manifest = table.manifest_reader().read(&file).await?;
                by_schema
                    .entry(manifest.metadata().schema_id())
                    .or_default()
                    .push((file, manifest));
            }
            for sources in by_schema.into_values().filter(|s| s.len() > 1) {
                let live: usize = sources
                    .iter()
                    .map(|(_, m)| m.entries().iter().filter(|e| e.is_alive()).count())
                    .sum();
                let mut merged = None;
                if live > 0 {
                    let key: Vec<_> = sources.iter().map(|(f, _)| ManifestKey::new(f)).collect();
                    let manifest = match state.merged.get(&key) {
                        Some(done) => done.clone(),
                        None => {
                            let manifest = merge(&mut ctx, &sources).await?;
                            state.merged.insert(key, manifest.clone());
                            manifest
                        }
                    };
                    merged = Some(manifest);
                    created += 1;
                }
                entries += live as u64;
                // The merged manifest takes the place of its first source.
                for (file, _) in sources {
                    replaced.insert(file.manifest_path, merged.take());
                }
            }
        }
        if replaced.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No manifests to merge",
            ));
        }

        let kept = current.len() - replaced.len();
        let mut properties = self.snapshot_properties.clone();
        properties.extend([
            (CREATED.to_string(), created.to_string()),
            (KEPT.to_string(), kept.to_string()),
            (REPLACED.to_string(), replaced.len().to_string()),
            (PROCESSED.to_string(), entries.to_string()),
        ]);
        let manifests: Vec<ManifestFile> = current
            .into_iter()
            .filter_map(|m| match replaced.remove(&m.manifest_path) {
                Some(merged) => merged,
                None => Some(m),
            })
            .collect();

        let manifest_list_path =
            manifest_list_path(table, snapshot_id, state.attempt, state.commit_uuid)?;
        state.attempt += 1;
        state
            .owned_artifacts
            .record_manifest_list(manifest_list_path.clone(), &manifests);
        let none: &[DataFile] = &[];
        write_snapshot_commit(table, SnapshotCommitInput {
            snapshot_id,
            manifest_list_path,
            operation: Operation::Replace,
            properties,
            added_files: none,
            removed_files: none,
            removed_delete_files: none,
            manifests,
            truncate_full_table: false,
        })
        .await
    }

    async fn cleanup(self, state: RewriteManifestsState, table: &Table, status: CommitStatus) {
        state
            .owned_artifacts
            .cleanup(table, state.snapshot_id, status)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Catalog;
    use crate::memory::tests::new_memory_catalog;
    use crate::spec::{DataContentType, ManifestContentType, ManifestStatus, PrimitiveType, Type};
    use crate::test_utils::{append_to, commit_with_fresh_state, data_file};
    use crate::transaction::snapshot::merging::{MergingIntent, MergingSnapshotProducer};
    use crate::transaction::tests::{make_v2_minimal_table, make_v3_minimal_table_in_catalog};
    use crate::transaction::{AddColumn, ApplyTransactionAction, Transaction};

    /// Every live file with all that a reader derives from its manifest entry.
    async fn live(table: &Table) -> Vec<(DataFile, Option<i64>, Option<i64>, Option<i64>)> {
        let mut files = vec![];
        for file in current_manifests(table).await.unwrap() {
            let manifest = table.manifest_reader().read(&file).await.unwrap();
            for e in manifest.entries().iter().filter(|e| e.is_alive()) {
                files.push((
                    e.data_file().clone(),
                    e.snapshot_id(),
                    e.sequence_number(),
                    e.file_sequence_number,
                ));
            }
        }
        files.sort_by(|a, b| a.0.file_path().cmp(b.0.file_path()));
        files
    }

    async fn append(catalog: &impl Catalog, table: &Table, path: &str) -> Table {
        let tx = Transaction::new(table);
        let action = tx.fast_append().add_data_files([data_file(table, path, 3)]);
        action.apply(tx).unwrap().commit(catalog).await.unwrap()
    }

    async fn rewrite(catalog: &impl Catalog, table: &Table) -> Result<Table> {
        let tx = Transaction::new(table);
        let action = tx.rewrite_manifests();
        action.apply(tx).unwrap().commit(catalog).await
    }

    fn summary(table: &Table, key: &str) -> String {
        let snapshot = table.metadata().current_snapshot().unwrap();
        snapshot.summary().additional_properties[key].clone()
    }

    #[tokio::test]
    async fn test_merges_small_manifests_and_keeps_every_entry() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v3_minimal_table_in_catalog(&catalog).await;
        for n in 0..5 {
            table = append(&catalog, &table, &format!("test/{n}.parquet")).await;
        }
        let before = live(&table).await;
        assert!(before.iter().all(|f| f.0.first_row_id().is_some()));
        assert_eq!(current_manifests(&table).await.unwrap().len(), 5);

        let after = rewrite(&catalog, &table).await.unwrap();
        assert_eq!(live(&after).await, before);
        let manifests = current_manifests(&after).await.unwrap();
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].existing_files_count, Some(5));
        assert_eq!(manifests[0].min_sequence_number, 1);

        let snapshot = after.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Replace);
        assert_eq!(summary(&after, CREATED), "1");
        assert_eq!(summary(&after, REPLACED), "5");
        assert_eq!(summary(&after, KEPT), "0");
        assert_eq!(summary(&after, PROCESSED), "5");
        for key in ["total-data-files", "total-records"] {
            assert_eq!(summary(&after, key), summary(&table, key));
        }

        // Nothing is left to do, and that changes nothing.
        let action = Transaction::new(&after).rewrite_manifests();
        assert!(action.plan(&after).await.unwrap().is_empty());
        let err = rewrite(&catalog, &after).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn test_rebases_onto_a_concurrent_append() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v3_minimal_table_in_catalog(&catalog).await;
        for n in 0..3 {
            table = append(&catalog, &table, &format!("test/{n}.parquet")).await;
        }
        let newer = append(&catalog, &table, "test/late.parquet").await;
        // Started from the table without the late file.
        let after = rewrite(&catalog, &table).await.unwrap();
        assert_eq!(live(&after).await, live(&newer).await);
    }

    #[tokio::test]
    async fn test_a_retry_reuses_what_it_merged_and_picks_up_the_new_manifest() {
        let mut table = make_v2_minimal_table();
        for n in 0..4 {
            table = append_to(&table, vec![data_file(&table, &format!("{n}.parquet"), 1)]).await;
        }
        let size = current_manifests(&table).await.unwrap()[0].manifest_length as u64;
        // Two manifests fit in one, so an append leaves the first groups as they were.
        let action = Transaction::new(&table)
            .rewrite_manifests()
            .with_target_size_bytes(size * 5 / 2);
        let plan = action.plan(&table).await.unwrap();
        assert_eq!(plan.iter().map(Vec::len).collect::<Vec<_>>(), [2, 2]);

        let mut state = action.new_state();
        action.commit(&mut state, &table).await.unwrap();
        assert_eq!(state.manifest_counter, 2);
        let newer = append_to(&table, vec![data_file(&table, "late.parquet", 1)]).await;
        let updates = action
            .commit(&mut state, &newer)
            .await
            .unwrap()
            .take_updates();
        let after = Transaction::update_table_metadata(newer.clone(), &updates).unwrap();
        assert_eq!(live(&after).await, live(&newer).await);
        assert_eq!(current_manifests(&after).await.unwrap().len(), 3);
        assert_eq!(state.manifest_counter, 2, "nothing was merged twice");
    }

    #[tokio::test]
    async fn test_manifests_at_the_target_size_are_left_alone() {
        let mut table = make_v2_minimal_table();
        for n in 0..3 {
            table = append_to(&table, vec![data_file(&table, &format!("{n}.parquet"), 1)]).await;
        }
        let action = Transaction::new(&table)
            .rewrite_manifests()
            .with_target_size_bytes(1);
        assert!(action.plan(&table).await.unwrap().is_empty());
        let err = commit_with_fresh_state(action, &table).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::PreconditionFailed);
    }

    #[tokio::test]
    async fn test_schemas_are_not_mixed() {
        let catalog = new_memory_catalog().await;
        let mut table = make_v3_minimal_table_in_catalog(&catalog).await;
        for n in 0..4 {
            if n == 2 {
                let tx = Transaction::new(&table);
                let action = tx.update_schema().add_column(AddColumn::optional(
                    "added",
                    Type::Primitive(PrimitiveType::Int),
                ));
                table = action.apply(tx).unwrap().commit(&catalog).await.unwrap();
            }
            table = append(&catalog, &table, &format!("test/{n}.parquet")).await;
        }
        let after = rewrite(&catalog, &table).await.unwrap();
        assert_eq!(live(&after).await, live(&table).await);
        let mut schemas = vec![];
        for file in current_manifests(&after).await.unwrap() {
            let manifest = after.manifest_reader().read(&file).await.unwrap();
            assert_eq!(manifest.entries().len(), 2);
            schemas.push(manifest.metadata().schema_id());
        }
        schemas.sort_unstable();
        assert_eq!(schemas.len(), 2);
        assert_ne!(schemas[0], schemas[1]);
    }

    #[tokio::test]
    async fn test_delete_files_stay_apart_and_removed_files_stay_removed() {
        let mut table = make_v2_minimal_table();
        for n in 0..3 {
            table = append_to(&table, vec![data_file(&table, &format!("{n}.parquet"), 1)]).await;
        }
        for n in 0..2 {
            let mut producer = MergingSnapshotProducer::new(
                MergingIntent::builder()
                    .operation(Operation::Overwrite)
                    .added_delete_files(vec![DataFile {
                        content: DataContentType::PositionDeletes,
                        ..data_file(&table, &format!("deletes-{n}.parquet"), 1)
                    }])
                    .removed_data_files(vec![data_file(&table, &format!("{n}.parquet"), 1)])
                    .build(),
            );
            let updates = producer.apply(&table).await.unwrap().take_updates();
            table = Transaction::update_table_metadata(table, &updates).unwrap();
        }
        let before = live(&table).await;
        assert_eq!(before.len(), 3);

        let action = Transaction::new(&table).rewrite_manifests();
        let updates = commit_with_fresh_state(action, &table)
            .await
            .unwrap()
            .take_updates();
        let after = Transaction::update_table_metadata(table.clone(), &updates).unwrap();
        assert_eq!(live(&after).await, before);
        let manifests = current_manifests(&after).await.unwrap();
        assert_eq!(manifests.len(), 2);
        for file in &manifests {
            let manifest = after.manifest_reader().read(file).await.unwrap();
            let files = if file.content == ManifestContentType::Data {
                1
            } else {
                2
            };
            assert_eq!(manifest.entries().len(), files);
            for e in manifest.entries() {
                assert_eq!(e.status(), ManifestStatus::Existing);
            }
        }
    }
}

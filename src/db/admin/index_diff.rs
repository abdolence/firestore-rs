//! Converts Firestore's listed protos into this crate's domain types, and diffs the result
//! against a declared [`FirestoreIndexParams`].
//!
//! Everything here is a pure function of its inputs, deliberately, so it stays unit-testable
//! without a server: [`plan_index_changes`] takes the state a `ListIndexes`/`ListFields` call
//! already fetched and never performs I/O of its own.

use crate::db::admin::index_models::{
    CanonicalFieldPath, CollectionGroupResourceName, FirestoreDatabaseEdition, IMPLIED_NAME_FIELD,
};
use crate::errors::FirestoreError;
use crate::{
    FirestoreCollectionId, FirestoreCompositeIndex, FirestoreExplicitFieldOverride,
    FirestoreFieldOverride, FirestoreFieldOverrideIndex, FirestoreFieldOverrideOutcome,
    FirestoreFieldTtlOutcome, FirestoreFieldTtlState, FirestoreGeoIndexConfig,
    FirestoreIndexDensity, FirestoreIndexField, FirestoreIndexFieldMode, FirestoreIndexId,
    FirestoreIndexListing, FirestoreIndexParams, FirestoreIndexPlan, FirestoreIndexQueryScope,
    FirestoreIndexState, FirestoreListedCompositeIndex, FirestoreListedField,
    FirestoreQueryDirection, FirestoreResult, FirestoreSearchIndexOptions,
    FirestoreUnrecognisedIndexItem, FirestoreVectorIndexConfig,
};
use gcloud_sdk::google::firestore::admin::v1::database::DatabaseEdition;
use gcloud_sdk::google::firestore::admin::v1::index::index_field::search_config::{
    SearchGeoSpec, SearchTextIndexSpec, SearchTextSpec, TextIndexType, TextMatchType,
};
use gcloud_sdk::google::firestore::admin::v1::index::index_field::{
    vector_config, ArrayConfig as ProtoArrayConfig, Order as ProtoOrder,
    SearchConfig as ProtoSearchConfig, ValueMode, VectorConfig as ProtoVectorConfig,
};
use gcloud_sdk::google::firestore::admin::v1::index::{
    ApiScope, Density as ProtoDensity, IndexField as ProtoIndexField,
    QueryScope as ProtoQueryScope, SearchIndexOptions, State as ProtoState,
};
use gcloud_sdk::google::firestore::admin::v1::{field, Field as ProtoField, Index as ProtoIndex};
use std::collections::HashSet;

/// The state Firestore already has for one collection group: its listed composite indexes and
/// the field resources that carry an explicit index or TTL configuration.
///
/// Built from a `ListIndexes` call and two `ListFields` calls
/// (`indexConfig.usesAncestorConfig:false` and `ttlConfig:*`); `fields` is the union of both.
/// Only the first `ListFields` call is filtered on `usesAncestorConfig`: a field reached only
/// through the `ttlConfig:*` listing can still carry an inherited (`uses_ancestor_config: true`)
/// index configuration, and [`plan_index_changes`] reads that as no override at all rather than
/// as one to revert. An entry this crate's domain model cannot convert (see
/// [`FirestoreUnrecognisedIndexItem`]) is not dropped: it is carried into the plan's
/// `unrecognised` list instead.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct FirestoreIndexExistingState {
    /// The collection group's currently listed composite indexes.
    pub indexes: Vec<ProtoIndex>,
    /// The collection group's field resources that carry an explicit index override, a TTL
    /// configuration, or both.
    pub fields: Vec<ProtoField>,
}

impl From<FirestoreIndexExistingState> for FirestoreIndexListing {
    fn from(existing: FirestoreIndexExistingState) -> Self {
        let mut listing = FirestoreIndexListing::default();
        for proto in existing.fields {
            let name = proto.name.clone();
            match FirestoreListedField::try_from(proto) {
                Ok(listed) => listing.fields.push(listed),
                Err(err) => listing.unrecognised.push(FirestoreUnrecognisedIndexItem {
                    name,
                    collection_group: None,
                    reason: err.unrecognised_reason(),
                }),
            }
        }
        for proto in existing.indexes {
            let name = proto.name.clone();
            match FirestoreListedCompositeIndex::try_from(proto) {
                Ok(listed) => listing.indexes.push(listed),
                Err(err) => listing
                    .unrecognised
                    .push(FirestoreUnrecognisedIndexItem::for_index(
                        name,
                        err.unrecognised_reason(),
                    )),
            }
        }
        listing
    }
}

impl FirestoreIndexListing {
    /// Listed fields carrying an explicit (or unrecognised) index override, as opposed to one
    /// inherited from the ancestor.
    pub(crate) fn field_overrides(&self) -> impl Iterator<Item = &FirestoreListedField> {
        self.fields.iter().filter(|f| {
            !matches!(
                f.index_override,
                None | Some(FirestoreFieldOverrideOutcome::Inherited)
            )
        })
    }

    pub(crate) fn ttl_fields(&self) -> impl Iterator<Item = &FirestoreListedField> {
        self.fields.iter().filter(|f| f.ttl.is_some())
    }
}

impl From<DatabaseEdition> for FirestoreDatabaseEdition {
    fn from(edition: DatabaseEdition) -> Self {
        match edition {
            DatabaseEdition::Enterprise => FirestoreDatabaseEdition::Enterprise,
            DatabaseEdition::Standard | DatabaseEdition::Unspecified => {
                FirestoreDatabaseEdition::Standard
            }
        }
    }
}

/// From the raw value of the Admin API's `Database.database_edition`.
impl From<i32> for FirestoreDatabaseEdition {
    fn from(reported: i32) -> Self {
        DatabaseEdition::try_from(reported)
            .map_or(FirestoreDatabaseEdition::Unknown(reported), Into::into)
    }
}

impl From<FirestoreIndexDensity> for ProtoDensity {
    fn from(density: FirestoreIndexDensity) -> Self {
        match density {
            FirestoreIndexDensity::SparseAll => ProtoDensity::SparseAll,
            FirestoreIndexDensity::SparseAny => ProtoDensity::SparseAny,
            FirestoreIndexDensity::Dense => ProtoDensity::Dense,
        }
    }
}

impl From<FirestoreIndexQueryScope> for ProtoQueryScope {
    fn from(scope: FirestoreIndexQueryScope) -> Self {
        match scope {
            FirestoreIndexQueryScope::Collection => ProtoQueryScope::Collection,
            FirestoreIndexQueryScope::AllDescendants => ProtoQueryScope::CollectionGroup,
        }
    }
}

/// Converts a listed query scope. `Unspecified` and `CollectionRecursive` (a Datastore-mode-only
/// scope no declaration can express) are rejected with distinct reasons, rather than folded into
/// "does not match", so a caller can tell a real mismatch from an item this crate cannot represent
/// at all.
impl TryFrom<ProtoQueryScope> for FirestoreIndexQueryScope {
    type Error = FirestoreError;

    fn try_from(scope: ProtoQueryScope) -> Result<Self, Self::Error> {
        match scope {
            ProtoQueryScope::Collection => Ok(FirestoreIndexQueryScope::Collection),
            ProtoQueryScope::CollectionGroup => Ok(FirestoreIndexQueryScope::AllDescendants),
            ProtoQueryScope::Unspecified => Err(FirestoreError::invalid_parameters(
                "query_scope",
                "query scope is unspecified",
            )),
            ProtoQueryScope::CollectionRecursive => Err(FirestoreError::invalid_parameters(
                "query_scope",
                "COLLECTION_RECURSIVE query scope has no domain equivalent",
            )),
        }
    }
}

/// Converts a listed `i32` query scope: the proto enum's own `TryFrom<i32>`, then
/// [`TryFrom<ProtoQueryScope> for FirestoreIndexQueryScope`]. An out-of-range raw value and a
/// known-but-unsupported scope both end up as this crate's own error, through the same `?` chain
/// a caller uses for any other fallible conversion.
impl TryFrom<i32> for FirestoreIndexQueryScope {
    type Error = FirestoreError;

    fn try_from(scope: i32) -> Result<Self, Self::Error> {
        let scope = ProtoQueryScope::try_from(scope).map_err(|_| {
            FirestoreError::invalid_parameters(
                "query_scope",
                format!("{scope} is not a known query scope"),
            )
        })?;
        FirestoreIndexQueryScope::try_from(scope)
    }
}

impl TryFrom<FirestoreIndexFieldMode> for ValueMode {
    type Error = FirestoreError;

    fn try_from(mode: FirestoreIndexFieldMode) -> Result<Self, Self::Error> {
        Ok(match mode {
            FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Ascending) => {
                ValueMode::Order(ProtoOrder::Ascending.into())
            }
            FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Descending) => {
                ValueMode::Order(ProtoOrder::Descending.into())
            }
            FirestoreIndexFieldMode::ArrayContains => {
                ValueMode::ArrayConfig(ProtoArrayConfig::Contains.into())
            }
            FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig { dimension }) => {
                ValueMode::VectorConfig(ProtoVectorConfig {
                    dimension: i32::try_from(dimension).map_err(|_| {
                        FirestoreError::invalid_parameters(
                            "dimension",
                            format!(
                                "vector dimension {dimension} exceeds the maximum representable value {}",
                                i32::MAX
                            ),
                        )
                    })?,
                    r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
                })
            }
            FirestoreIndexFieldMode::Text => ValueMode::SearchConfig(ProtoSearchConfig {
                text_spec: Some(SearchTextSpec {
                    index_specs: vec![SearchTextIndexSpec {
                        index_type: TextIndexType::Tokenized.into(),
                        match_type: TextMatchType::MatchGlobally.into(),
                    }],
                }),
                geo_spec: None,
            }),
            FirestoreIndexFieldMode::Geo(FirestoreGeoIndexConfig {
                geo_json_indexing_disabled,
            }) => ValueMode::SearchConfig(ProtoSearchConfig {
                text_spec: None,
                geo_spec: Some(SearchGeoSpec {
                    geo_json_indexing_disabled,
                }),
            }),
        })
    }
}

/// Converts a listed value mode. A search config converts when it holds one text spec, tokenised
/// and matched globally, or one geo spec: the two kinds of search field Firestore offers. Any
/// other search config, and an unspecified order, is rejected rather than guessed at; both make
/// the containing index or field unrecognised instead of silently mismatched.
impl TryFrom<ValueMode> for FirestoreIndexFieldMode {
    type Error = FirestoreError;

    fn try_from(mode: ValueMode) -> Result<Self, Self::Error> {
        match mode {
            ValueMode::Order(order) => match ProtoOrder::try_from(order) {
                Ok(ProtoOrder::Ascending) => Ok(FirestoreIndexFieldMode::Order(
                    FirestoreQueryDirection::Ascending,
                )),
                Ok(ProtoOrder::Descending) => Ok(FirestoreIndexFieldMode::Order(
                    FirestoreQueryDirection::Descending,
                )),
                Ok(ProtoOrder::Unspecified) | Err(_) => Err(FirestoreError::invalid_parameters(
                    "value_mode",
                    format!("order {order} is unspecified or unknown"),
                )),
            },
            ValueMode::ArrayConfig(array_config) => {
                match ProtoArrayConfig::try_from(array_config) {
                    Ok(ProtoArrayConfig::Contains) => Ok(FirestoreIndexFieldMode::ArrayContains),
                    Ok(ProtoArrayConfig::Unspecified) | Err(_) => {
                        Err(FirestoreError::invalid_parameters(
                            "value_mode",
                            format!("array config {array_config} is unspecified or unknown"),
                        ))
                    }
                }
            }
            ValueMode::VectorConfig(vector) => {
                let dimension = u32::try_from(vector.dimension).map_err(|_| {
                    FirestoreError::invalid_parameters(
                        "dimension",
                        format!("listed vector dimension {} is negative", vector.dimension),
                    )
                })?;
                Ok(FirestoreIndexFieldMode::Vector(
                    FirestoreVectorIndexConfig::new(dimension),
                ))
            }
            ValueMode::SearchConfig(search) => match (&search.text_spec, &search.geo_spec) {
                (Some(text), None)
                    if matches!(
                        text.index_specs.as_slice(),
                        [spec] if spec.index_type() == TextIndexType::Tokenized
                            && spec.match_type() == TextMatchType::MatchGlobally
                    ) =>
                {
                    Ok(FirestoreIndexFieldMode::Text)
                }
                (None, Some(geo)) => Ok(FirestoreIndexFieldMode::Geo(FirestoreGeoIndexConfig {
                    geo_json_indexing_disabled: geo.geo_json_indexing_disabled,
                })),
                _ => Err(FirestoreError::invalid_parameters(
                    "value_mode",
                    format!("search config {search:?} has no domain equivalent"),
                )),
            },
        }
    }
}

impl TryFrom<FirestoreIndexField> for ProtoIndexField {
    type Error = FirestoreError;

    fn try_from(field: FirestoreIndexField) -> Result<Self, Self::Error> {
        Ok(ProtoIndexField {
            field_path: field.field_path,
            value_mode: Some(ValueMode::try_from(field.mode)?),
        })
    }
}

/// Converts a listed index field. A field that carries no value mode at all is rejected rather
/// than treated as a plain mismatch.
impl TryFrom<ProtoIndexField> for FirestoreIndexField {
    type Error = FirestoreError;

    fn try_from(field: ProtoIndexField) -> Result<Self, Self::Error> {
        let value_mode = field.value_mode.ok_or_else(|| {
            FirestoreError::invalid_parameters("value_mode", "field carries no value mode")
        })?;
        Ok(FirestoreIndexField::new(
            CanonicalFieldPath::from(field.field_path.as_str()).to_string(),
            FirestoreIndexFieldMode::try_from(value_mode)?,
        ))
    }
}

/// Converts a declared composite index to the proto shape `CreateIndex` sends. The result never
/// carries a `__name__` field the declaration does not state: a Standard edition database appends
/// it on creation with the implied direction.
impl TryFrom<FirestoreCompositeIndex> for ProtoIndex {
    type Error = FirestoreError;

    fn try_from(index: FirestoreCompositeIndex) -> Result<Self, Self::Error> {
        Ok(ProtoIndex {
            query_scope: ProtoQueryScope::from(index.query_scope).into(),
            api_scope: ApiScope::AnyApi.into(),
            fields: index
                .fields
                .into_iter()
                .map(ProtoIndexField::try_from)
                .collect::<Result<Vec<_>, _>>()?,
            search_index_options: index.search_options.map(Into::into),
            unique: index.unique,
            density: index
                .density
                .map_or(ProtoDensity::Unspecified, ProtoDensity::from)
                .into(),
            ..Default::default()
        })
    }
}

impl From<FirestoreSearchIndexOptions> for SearchIndexOptions {
    fn from(options: FirestoreSearchIndexOptions) -> Self {
        SearchIndexOptions {
            text_language: options.text_language.unwrap_or_default(),
            text_language_override_field_path: options
                .text_language_override_field_path
                .unwrap_or_default(),
        }
    }
}

/// An empty string is how proto3 carries an option left unset.
impl From<SearchIndexOptions> for FirestoreSearchIndexOptions {
    fn from(options: SearchIndexOptions) -> Self {
        FirestoreSearchIndexOptions {
            text_language: Some(options.text_language).filter(|language| !language.is_empty()),
            text_language_override_field_path: Some(options.text_language_override_field_path)
                .filter(|path| !path.is_empty()),
        }
    }
}

/// Converts a listed composite index into the same shape a declaration takes, so the two can be
/// compared as domain values. A non-`ANY_API` scope, an unrepresentable query scope or a field
/// this crate cannot express fails the whole conversion, so the caller reports the index as
/// unrecognised instead of matching it field-by-field against a declaration it could never equal.
///
/// The `api_scope` check is inlined rather than shared with [`TryFrom<ProtoIndex> for
/// FirestoreFieldOverrideIndex`] below: it is a validation, not a conversion between two named
/// types, so it has no `From`/`TryFrom` home to live in.
impl TryFrom<ProtoIndex> for FirestoreCompositeIndex {
    type Error = FirestoreError;

    fn try_from(index: ProtoIndex) -> Result<Self, Self::Error> {
        match ApiScope::try_from(index.api_scope) {
            Ok(ApiScope::AnyApi) => {}
            Ok(other) => {
                return Err(FirestoreError::invalid_parameters(
                    "api_scope",
                    format!("API scope {} is not supported", other.as_str_name()),
                ))
            }
            Err(_) => {
                return Err(FirestoreError::invalid_parameters(
                    "api_scope",
                    format!("{} is not a known API scope", index.api_scope),
                ))
            }
        }
        if index.multikey {
            return Err(FirestoreError::invalid_parameters(
                "multikey",
                "a multikey index is not supported",
            ));
        }
        if index.shard_count != 0 {
            return Err(FirestoreError::invalid_parameters(
                "shard_count",
                format!("an index of {} shards is not supported", index.shard_count),
            ));
        }
        let query_scope = FirestoreIndexQueryScope::try_from(index.query_scope)?;
        // The proto marks `Unspecified` input only, so a listing that carries it left the density
        // to the database's default, the same as a declaration without one.
        let density = match ProtoDensity::try_from(index.density) {
            Ok(ProtoDensity::Unspecified) => None,
            Ok(ProtoDensity::SparseAll) => Some(FirestoreIndexDensity::SparseAll),
            Ok(ProtoDensity::SparseAny) => Some(FirestoreIndexDensity::SparseAny),
            Ok(ProtoDensity::Dense) => Some(FirestoreIndexDensity::Dense),
            Err(_) => {
                return Err(FirestoreError::invalid_parameters(
                    "density",
                    format!("{} is not a known index density", index.density),
                ))
            }
        };
        let fields = index
            .fields
            .into_iter()
            .map(FirestoreIndexField::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(FirestoreCompositeIndex {
            fields,
            query_scope,
            search_options: index.search_index_options.map(Into::into),
            unique: index.unique,
            density,
        })
    }
}

/// Converts a listed index resource: its resource name, the group and ID that name holds, and
/// its lifecycle state, plus the composite index itself.
///
/// # Errors
/// Fails, among the reasons [`TryFrom<ProtoIndex> for FirestoreCompositeIndex`] gives, when the
/// resource name does not have the `.../collectionGroups/{group}/indexes/{id}` shape.
impl TryFrom<ProtoIndex> for FirestoreListedCompositeIndex {
    type Error = FirestoreError;

    fn try_from(index: ProtoIndex) -> Result<Self, Self::Error> {
        let name = index.name.clone();
        let resource = CollectionGroupResourceName::parse(&name, "indexes")
            .filter(|resource| !resource.item.contains('/'))
            .ok_or_else(|| {
                FirestoreError::invalid_parameters(
                    "name",
                    format!("not an index resource name: {name}"),
                )
            })?;
        let collection_group = FirestoreCollectionId::new(resource.collection_group)?;
        let id = FirestoreIndexId::new(resource.item)?;
        let state =
            FirestoreIndexState::try_from(ProtoState::try_from(index.state).map_err(|_| {
                FirestoreError::invalid_parameters(
                    "state",
                    format!("{} is not a known index state", index.state),
                )
            })?)?;
        let index = FirestoreCompositeIndex::try_from(index)?;
        Ok(FirestoreListedCompositeIndex {
            name,
            collection_group,
            id,
            state,
            index,
        })
    }
}

/// Converts a listed index state. `Unspecified` is rejected rather than read as `Ready`: an
/// unknown or unspecified server state must not be treated as healthy, and a rejected state
/// makes the whole index unrecognised rather than eligible for pruning.
impl TryFrom<ProtoState> for FirestoreIndexState {
    type Error = FirestoreError;

    fn try_from(state: ProtoState) -> Result<Self, Self::Error> {
        match state {
            ProtoState::Creating => Ok(FirestoreIndexState::Creating),
            ProtoState::Ready => Ok(FirestoreIndexState::Ready),
            ProtoState::NeedsRepair => Ok(FirestoreIndexState::NeedsRepair),
            ProtoState::Unspecified => Err(FirestoreError::invalid_parameters(
                "state",
                "index state is unspecified",
            )),
        }
    }
}

/// Converts a single-field index entry to the proto shape a [`field::IndexConfig`] carries.
impl TryFrom<FirestoreFieldOverrideIndex> for ProtoIndex {
    type Error = FirestoreError;

    fn try_from(entry: FirestoreFieldOverrideIndex) -> Result<Self, Self::Error> {
        Ok(ProtoIndex {
            query_scope: ProtoQueryScope::from(entry.query_scope).into(),
            api_scope: ApiScope::AnyApi.into(),
            // The field path is the owning `Field` resource's own path and may be omitted here,
            // per the admin API docs for single-field indexes.
            fields: vec![ProtoIndexField {
                field_path: String::new(),
                value_mode: Some(ValueMode::try_from(entry.mode)?),
            }],
            ..Default::default()
        })
    }
}

/// Converts one listed entry of a `field::IndexConfig` (a single-field index). Shares the
/// query-scope and value-mode conversions with the composite-index path, since a single-field
/// index is the same `Index` message with exactly one field.
impl TryFrom<ProtoIndex> for FirestoreFieldOverrideIndex {
    type Error = FirestoreError;

    fn try_from(index: ProtoIndex) -> Result<Self, Self::Error> {
        match ApiScope::try_from(index.api_scope) {
            Ok(ApiScope::AnyApi) => {}
            Ok(other) => {
                return Err(FirestoreError::invalid_parameters(
                    "api_scope",
                    format!("API scope {} is not supported", other.as_str_name()),
                ))
            }
            Err(_) => {
                return Err(FirestoreError::invalid_parameters(
                    "api_scope",
                    format!("{} is not a known API scope", index.api_scope),
                ))
            }
        }
        let query_scope = FirestoreIndexQueryScope::try_from(index.query_scope)?;
        let value_mode = index
            .fields
            .into_iter()
            .next()
            .and_then(|field| field.value_mode)
            .ok_or_else(|| {
                FirestoreError::invalid_parameters(
                    "value_mode",
                    "single-field index carries no field entry",
                )
            })?;
        let mode = FirestoreIndexFieldMode::try_from(value_mode)?;
        Ok(FirestoreFieldOverrideIndex { query_scope, mode })
    }
}

/// Converts a declared field override to the `Field.index_config` shape `UpdateField` sends.
/// `uses_ancestor_config` and `reverting` are left at their `Default` (`false`): a declaration is
/// always an explicit, non-inherited override, never a request to revert one.
impl TryFrom<FirestoreFieldOverride> for field::IndexConfig {
    type Error = FirestoreError;

    fn try_from(field_override: FirestoreFieldOverride) -> Result<Self, Self::Error> {
        Ok(field::IndexConfig {
            indexes: field_override
                .indexes
                .into_iter()
                .map(ProtoIndex::try_from)
                .collect::<Result<Vec<_>, _>>()?,
            ..Default::default()
        })
    }
}

/// Converts a listed field's TTL configuration state. An unspecified state is rejected: a field
/// resource only carries a `ttl_config` once TTL has been requested for it, so `UNSPECIFIED`
/// there is itself unrecognised data, not "no TTL".
impl TryFrom<field::TtlConfig> for FirestoreFieldTtlState {
    type Error = FirestoreError;

    fn try_from(config: field::TtlConfig) -> Result<Self, Self::Error> {
        match field::ttl_config::State::try_from(config.state) {
            Ok(field::ttl_config::State::Creating) => Ok(FirestoreFieldTtlState::Creating),
            Ok(field::ttl_config::State::Active) => Ok(FirestoreFieldTtlState::Active),
            Ok(field::ttl_config::State::NeedsRepair) => Ok(FirestoreFieldTtlState::NeedsRepair),
            Ok(field::ttl_config::State::Unspecified) | Err(_) => {
                Err(FirestoreError::invalid_parameters(
                    "ttl_config.state",
                    format!("ttl state {} is unspecified or unknown", config.state),
                ))
            }
        }
    }
}

/// Converts one field resource's index-override half, when it carries an `index_config` at all -
/// see [`From<ProtoField> for FirestoreListedField`] below for the `None` case (no `index_config`
/// at all). Infallible: a config this crate cannot represent becomes
/// [`Unrecognised`](FirestoreFieldOverrideOutcome::Unrecognised) rather than failing the
/// conversion, so it stays independent of the TTL half.
impl From<field::IndexConfig> for FirestoreFieldOverrideOutcome {
    fn from(config: field::IndexConfig) -> Self {
        if config.uses_ancestor_config {
            return FirestoreFieldOverrideOutcome::Inherited;
        }
        let reverting = config.reverting;
        match config
            .indexes
            .into_iter()
            .map(FirestoreFieldOverrideIndex::try_from)
            .collect::<FirestoreResult<Vec<_>>>()
        {
            Ok(indexes) => {
                FirestoreFieldOverrideOutcome::Explicit(FirestoreExplicitFieldOverride {
                    indexes,
                    reverting,
                })
            }
            Err(err) => FirestoreFieldOverrideOutcome::Unrecognised(err.unrecognised_reason()),
        }
    }
}

/// Converts one field resource's TTL half, when it carries a `ttl_config` at all. Infallible for
/// the same reason as [`From<field::IndexConfig> for FirestoreFieldOverrideOutcome`]: an
/// unrecognisable state becomes [`Unrecognised`](FirestoreFieldTtlOutcome::Unrecognised) rather
/// than failing the whole field.
impl From<field::TtlConfig> for FirestoreFieldTtlOutcome {
    fn from(config: field::TtlConfig) -> Self {
        match FirestoreFieldTtlState::try_from(config) {
            Ok(state) => FirestoreFieldTtlOutcome::Configured(state),
            Err(err) => FirestoreFieldTtlOutcome::Unrecognised(err.unrecognised_reason()),
        }
    }
}

/// Converts a listed field resource. The override half and the TTL half each carry their own
/// outcome (see [`FirestoreFieldOverrideOutcome`] and [`FirestoreFieldTtlOutcome`]), so a field
/// resource with a valid override alongside an unrecognisable TTL state - or the reverse - keeps
/// its valid half instead of losing it to a whole-field conversion failure.
/// `plan_index_changes` reads each `Unrecognised` half into the plan's own `unrecognised` list.
/// The field path is kept in its canonical spelling, the one a declared path is compared in.
///
/// # Errors
/// Fails only when the resource name does not have the
/// `.../collectionGroups/{group}/fields/{path}` shape.
impl TryFrom<ProtoField> for FirestoreListedField {
    type Error = FirestoreError;

    fn try_from(field: ProtoField) -> Result<Self, Self::Error> {
        let resource =
            CollectionGroupResourceName::parse(&field.name, "fields").ok_or_else(|| {
                FirestoreError::invalid_parameters(
                    "name",
                    format!("not a field resource name: {}", field.name),
                )
            })?;
        let collection_group = FirestoreCollectionId::new(resource.collection_group)?;
        let field_path = CanonicalFieldPath::from(resource.item).to_string();
        Ok(FirestoreListedField {
            name: field.name,
            collection_group,
            field_path,
            index_override: field.index_config.map(Into::into),
            ttl: field.ttl_config.map(Into::into),
        })
    }
}

impl FirestoreCompositeIndex {
    /// This index's search options, each unset one filled in as Firestore lists it for a text
    /// index created without it. Firestore lists no options for a geo index, so filling both
    /// sides of a comparison the same way lets a declaration that leaves them unset match its
    /// own listing.
    fn listed_search_options(&self) -> FirestoreSearchIndexOptions {
        let options = self
            .search_options
            .clone()
            .unwrap_or_else(FirestoreSearchIndexOptions::new);
        FirestoreSearchIndexOptions {
            text_language: Some(
                options.text_language.unwrap_or_else(|| {
                    FirestoreSearchIndexOptions::DEFAULT_TEXT_LANGUAGE.to_string()
                }),
            ),
            text_language_override_field_path: Some(
                options
                    .text_language_override_field_path
                    .unwrap_or_else(|| {
                        FirestoreSearchIndexOptions::DEFAULT_TEXT_LANGUAGE_OVERRIDE_FIELD_PATH
                            .to_string()
                    }),
            ),
        }
    }

    /// This index with every field path spelled canonically (see [`CanonicalFieldPath`]), the
    /// spelling a listed index already carries, so the two compare field by field.
    fn with_canonical_field_paths(&self) -> Self {
        Self {
            fields: self
                .fields
                .iter()
                .map(|field| {
                    FirestoreIndexField::new(
                        CanonicalFieldPath::from(field.field_path.as_str()).to_string(),
                        field.mode.clone(),
                    )
                })
                .collect(),
            ..self.clone()
        }
    }

    /// The field list Firestore would store for this declaration if it inserted `__name__` on its
    /// own: appended after the last field in that field's direction (ascending when the last
    /// field is not directional), or, when the last field is a vector field, `__name__ ASC`
    /// inserted directly before it instead: Firestore lists a lone-vector declaration as
    /// `[__name__ ASC, <vector field>]`.
    ///
    /// Used only to break a tie between several listed indexes that already match `self` once
    /// `__name__` is ignored (see [`composite_index_matches`]) - never to decide whether a listed
    /// index matches in the first place, since Firestore's actual placement is exactly the fact
    /// this method cannot be relied on to predict for every index shape.
    fn with_default_implied_name(&self) -> Vec<FirestoreIndexField> {
        let mut fields = self.fields.clone();
        match fields.pop() {
            Some(last) if matches!(last.mode, FirestoreIndexFieldMode::Vector(_)) => {
                fields.push(FirestoreIndexField::new(
                    IMPLIED_NAME_FIELD.to_string(),
                    FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Ascending),
                ));
                fields.push(last);
            }
            Some(last) => {
                let direction = match &last.mode {
                    FirestoreIndexFieldMode::Order(direction) => direction.clone(),
                    _ => FirestoreQueryDirection::Ascending,
                };
                fields.push(last);
                fields.push(FirestoreIndexField::new(
                    IMPLIED_NAME_FIELD.to_string(),
                    FirestoreIndexFieldMode::Order(direction),
                ));
            }
            None => {}
        }
        fields
    }
}

/// Strips an implicit `__name__` field from `listed`, when `declared` omits `__name__` and
/// `listed` carries exactly one more field than `declared`, at the one position Firestore is
/// known to place it (trailing for an ordinary index, or directly before a terminal vector field).
/// Its direction is never checked, since a declaration that omits `__name__` never states one.
/// Returns `None` when `listed` does not have that shape, which means it is not a match for
/// `declared` at all.
fn strip_implied_name_at_expected_position(
    declared: &[FirestoreIndexField],
    listed: &[FirestoreIndexField],
) -> Option<Vec<FirestoreIndexField>> {
    if listed.len() == declared.len() {
        return Some(listed.to_vec());
    }
    if listed.len() != declared.len() + 1 {
        return None;
    }
    let vector_last = matches!(
        declared.last().map(|field| &field.mode),
        Some(FirestoreIndexFieldMode::Vector(_))
    );
    let name_position = if vector_last {
        declared.len() - 1
    } else {
        declared.len()
    };
    let candidate = &listed[name_position];
    if candidate.field_path != IMPLIED_NAME_FIELD
        || !matches!(candidate.mode, FirestoreIndexFieldMode::Order(_))
    {
        return None;
    }
    let mut without_name = listed.to_vec();
    without_name.remove(name_position);
    Some(without_name)
}

/// Whether `declared` and `listed` are the same index on a database of `edition`.
///
/// Two indexes over the same fields are different indexes when one is unique and the other is
/// not. A declared density must equal the listed one; a declaration without a density matches a
/// listed index of any density.
///
/// An Enterprise edition database appends no `__name__` field, so there the fields compare as
/// they are. On Standard, a declaration that does not mention `__name__` matches a listed index
/// with an implicit `__name__` removed only from the one position Firestore is known to place it
/// at (see [`strip_implied_name_at_expected_position`]); a `__name__` field anywhere else makes
/// `listed` a different index. A declaration that mentions `__name__` explicitly is compared
/// field-for-field, position included, since the caller is then asserting a specific shape rather
/// than leaving it to Firestore.
///
/// Field paths compare in their canonical spelling (see [`CanonicalFieldPath`]).
pub(crate) fn composite_index_matches(
    declared: &FirestoreCompositeIndex,
    listed: &FirestoreCompositeIndex,
    edition: FirestoreDatabaseEdition,
) -> bool {
    if declared.query_scope != listed.query_scope
        || declared.unique != listed.unique
        || declared
            .density
            .is_some_and(|density| listed.density != Some(density))
        || declared.listed_search_options() != listed.listed_search_options()
    {
        return false;
    }
    let declared = declared.with_canonical_field_paths();
    let listed = listed.with_canonical_field_paths();
    if edition == FirestoreDatabaseEdition::Enterprise
        || declared
            .fields
            .iter()
            .any(|field| field.field_path == IMPLIED_NAME_FIELD)
    {
        return declared.fields == listed.fields;
    }
    match strip_implied_name_at_expected_position(&declared.fields, &listed.fields) {
        Some(listed_without_name) => declared.fields == listed_without_name,
        None => false,
    }
}

pub(crate) fn override_index_set(
    indexes: &[FirestoreFieldOverrideIndex],
) -> HashSet<(FirestoreIndexQueryScope, FirestoreIndexFieldMode)> {
    indexes
        .iter()
        .map(|entry| (entry.query_scope, entry.mode.clone()))
        .collect()
}

/// Whether `listed`'s index configuration already matches `declared`, as sets of
/// `(query_scope, mode)`.
///
/// A field with no listed index configuration at all never matches: even a declared `exempt()`
/// must be written explicitly, because the server's un-configured default is the automatic index
/// set, not exemption.
fn field_override_matches(
    declared: &FirestoreFieldOverride,
    listed: &FirestoreListedField,
) -> bool {
    let Some(FirestoreFieldOverrideOutcome::Explicit(explicit)) = &listed.index_override else {
        return false;
    };
    override_index_set(&declared.indexes) == override_index_set(&explicit.indexes)
}

impl FirestoreError {
    /// Describes this error the way an unrecognised listed item's `reason` should read: a plain
    /// description of what was wrong with the server data, not a client-facing "invalid
    /// parameters" message (the item was never a parameter the caller supplied).
    pub(super) fn unrecognised_reason(&self) -> String {
        match self {
            FirestoreError::InvalidParametersError(details) => details.public.error.clone(),
            other => other.to_string(),
        }
    }
}

/// Compares a declared [`FirestoreIndexParams`] against `listing`, the already-fetched listed
/// state of the one collection group it owns.
///
/// Re-validates `params` itself, the same structural check the fluent `.plan()`/`.sync()`
/// terminals already run before calling in, so every caller gets it - including a
/// `FirestoreIndexSupport` implementation that reaches this function some other way.
///
/// On an Enterprise edition database, which stores nothing for a field exemption, a declared
/// exemption is reported unchanged and never planned.
///
/// A listed index or field this crate's domain model cannot represent - a search config other
/// than one text or geo spec, a MongoDB-compat or Datastore-mode API scope, `COLLECTION_RECURSIVE`,
/// a multikey or sharded index, an unspecified or unknown order, array config, index state or TTL
/// state - is reported in the returned plan's `unrecognised` list. It is never matched against a
/// declaration and never planned for deletion or revert, even when pruning: this crate cannot know
/// that removing it is what the declaration intends.
///
/// `prune` decides where every other undeclared item goes: into the lists `.sync()` acts on
/// (`delete_indexes`, `revert_fields`, `disable_ttl`), or into the `kept_undeclared_*` lists.
pub(crate) fn plan_index_changes(
    params: &FirestoreIndexParams,
    listing: &FirestoreIndexListing,
    edition: FirestoreDatabaseEdition,
    prune: bool,
) -> FirestoreResult<FirestoreIndexPlan> {
    crate::validate_index_params(params)?;

    let mut plan = FirestoreIndexPlan {
        unrecognised: listing.unrecognised_items().collect(),
        ..Default::default()
    };

    let listed_indexes = &listing.indexes;
    let listed_fields = &listing.fields;

    let mut matched_listed_index = vec![false; listed_indexes.len()];
    for declared in &params.composite_indexes {
        let candidates: Vec<usize> = listed_indexes
            .iter()
            .enumerate()
            .filter(|(position, listed)| {
                !matched_listed_index[*position]
                    && composite_index_matches(declared, &listed.index, edition)
            })
            .map(|(position, _)| position)
            .collect();

        // Several listed indexes can match one declaration once `__name__` is ignored - the
        // default-placement one wins, so a legitimate duplicate left over from a previous
        // creation is what ends up eligible for pruning rather than the live index.
        let default_fields = declared
            .with_canonical_field_paths()
            .with_default_implied_name();
        let found = match candidates.len() {
            0 => None,
            1 => Some(candidates[0]),
            _ => Some(
                candidates
                    .iter()
                    .find(|&&position| listed_indexes[position].index.fields == default_fields)
                    .copied()
                    .unwrap_or(candidates[0]),
            ),
        };

        match found {
            None => plan.create_indexes.push(declared.clone()),
            Some(position) => {
                matched_listed_index[position] = true;
                match listed_indexes[position].state {
                    FirestoreIndexState::Creating => plan.pending.push(declared.clone()),
                    FirestoreIndexState::NeedsRepair => plan.needs_repair.push(declared.clone()),
                    FirestoreIndexState::Ready => plan.unchanged.push(declared.clone()),
                }
            }
        }
    }
    for (position, listed) in listed_indexes.iter().enumerate() {
        if !matched_listed_index[position] {
            if prune {
                plan.delete_indexes.push(listed.clone());
            } else {
                plan.kept_undeclared_indexes.push(listed.clone());
            }
        }
    }

    // A listed field's path is already canonical (see `TryFrom<ProtoField>`); a declared one is
    // made so here, so two spellings of one field never read as two fields.
    let declared_override_paths: HashSet<CanonicalFieldPath> = params
        .field_overrides
        .iter()
        .map(|f| CanonicalFieldPath::from(f.target.as_str()))
        .collect();
    for declared in &params.field_overrides {
        let declared_path = CanonicalFieldPath::from(declared.target.as_str());
        let listed_override = listed_fields
            .iter()
            .find(|f| f.field_path == declared_path.as_str())
            .and_then(|listed| {
                listed
                    .index_override
                    .as_ref()
                    .map(|outcome| (listed, outcome))
            });
        match listed_override {
            // The listed override carries data this crate cannot read (already in
            // `plan.unrecognised`, above); planning an update here would overwrite
            // configuration the caller has no way to know it is about to discard.
            Some((_, FirestoreFieldOverrideOutcome::Unrecognised(_))) => {}
            // A revert already under way is not "up to date": once it finishes the field will no
            // longer carry this override, and only the next sync can plan it back without racing
            // Firestore's own in-flight change.
            Some((listed, FirestoreFieldOverrideOutcome::Explicit(explicit)))
                if explicit.reverting =>
            {
                plan.reverting_fields.push(listed.clone());
            }
            Some((listed, FirestoreFieldOverrideOutcome::Explicit(_))) => {
                if field_override_matches(declared, listed) {
                    plan.unchanged_fields.push(declared.clone());
                } else {
                    plan.update_fields.push(declared.clone());
                }
            }
            // An Enterprise edition database has no single-field indexes to exempt a field from,
            // so the exemption already holds. A written one would never read back either: the
            // edition stores nothing for an exemption it accepts.
            None | Some((_, FirestoreFieldOverrideOutcome::Inherited))
                if edition == FirestoreDatabaseEdition::Enterprise
                    && declared.indexes.is_empty() =>
            {
                plan.unchanged_fields.push(declared.clone());
            }
            None | Some((_, FirestoreFieldOverrideOutcome::Inherited)) => {
                plan.update_fields.push(declared.clone());
            }
        }
    }
    for listed in listed_fields {
        let Some(FirestoreFieldOverrideOutcome::Explicit(explicit)) = &listed.index_override else {
            continue;
        };
        // A field already `reverting` has an in-flight change back to the ancestor's config;
        // planning another revert for it would just repeat a change already under way.
        if !explicit.reverting
            && !declared_override_paths
                .contains(&CanonicalFieldPath::from(listed.field_path.as_str()))
        {
            if prune {
                plan.revert_fields.push(listed.clone());
            } else {
                plan.kept_undeclared_fields.push(listed.clone());
            }
        }
    }

    let declared_ttl_paths: HashSet<CanonicalFieldPath> = params
        .ttl_fields
        .iter()
        .map(|path| CanonicalFieldPath::from(path.as_str()))
        .collect();
    for declared_path in &params.ttl_fields {
        let canonical_path = CanonicalFieldPath::from(declared_path.as_str());
        let listed_ttl = listed_fields
            .iter()
            .find(|f| f.field_path == canonical_path.as_str())
            .and_then(|f| f.ttl.as_ref());
        match listed_ttl {
            None => plan.enable_ttl.push(declared_path.clone()),
            // Report-only, the same as every other unrecognised item: this crate cannot tell
            // what an unrecognised TTL state actually means on the server, so it must not
            // overwrite it by planning an enable.
            Some(FirestoreFieldTtlOutcome::Unrecognised(_)) => {}
            Some(FirestoreFieldTtlOutcome::Configured(FirestoreFieldTtlState::Creating)) => {
                plan.pending_ttl.push(declared_path.clone())
            }
            Some(FirestoreFieldTtlOutcome::Configured(FirestoreFieldTtlState::NeedsRepair)) => {
                plan.needs_repair_ttl.push(declared_path.clone())
            }
            Some(FirestoreFieldTtlOutcome::Configured(FirestoreFieldTtlState::Active)) => {
                plan.unchanged_ttl.push(declared_path.clone())
            }
        }
    }
    for listed in listed_fields {
        if matches!(listed.ttl, Some(FirestoreFieldTtlOutcome::Configured(_)))
            && !declared_ttl_paths.contains(&CanonicalFieldPath::from(listed.field_path.as_str()))
        {
            if prune {
                plan.disable_ttl.push(listed.clone());
            } else {
                plan.kept_undeclared_ttl.push(listed.clone());
            }
        }
    }

    // Firestore allows one TTL field per group and refuses a second enable only at the write,
    // with a RESOURCE_EXHAUSTED that retrying cannot clear. Refusing it here keeps the sync's
    // earlier writes from going out first.
    if let (Some(declared), Some(listed)) =
        (plan.enable_ttl.first(), plan.kept_undeclared_ttl.first())
    {
        return Err(FirestoreError::invalid_parameters(
            "ttl_fields",
            format!(
                "{declared} cannot be enabled while {} keeps its TTL: Firestore allows one TTL \
                 field per collection group; prune_undeclared() disables the listed one",
                listed.field_path
            ),
        ));
    }

    Ok(plan)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::db::admin::index_models::FirestoreDatabaseEdition::Standard;
    use crate::db::admin::indexes::tests::decode_captured_fields;
    use crate::{FirestoreCollectionId, FirestoreFieldOverrideTarget};

    /// The `users` group's resource path on [`FakeFirestore`](crate::db::fake_firestore), so a
    /// listed item built here also belongs to the group a fake-server test's `FirestoreDb` owns.
    pub(crate) const USERS_GROUP_PATH: &str =
        "projects/fake-firestore/databases/(default)/collectionGroups/users";

    /// Whether `err` is an `InvalidParametersError` about the parameters field `field`.
    pub(crate) fn is_invalid_parameter(err: &FirestoreError, field: &str) -> bool {
        matches!(
            err,
            FirestoreError::InvalidParametersError(invalid) if invalid.public.field == field
        )
    }

    fn users_params() -> FirestoreIndexParams {
        FirestoreIndexParams::new(FirestoreCollectionId::from_static("users"))
    }

    fn asc_field(path: &str) -> FirestoreIndexField {
        FirestoreIndexField::new(
            path.to_string(),
            FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Ascending),
        )
    }

    fn desc_field(path: &str) -> FirestoreIndexField {
        FirestoreIndexField::new(
            path.to_string(),
            FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Descending),
        )
    }

    /// A listed composite index with `fields`, `scope` and `state`, at a fixed placeholder
    /// resource name. `pub(crate)` so other admin test modules can build a listed index without
    /// their own copy of this shape.
    pub(crate) fn listed_index(
        fields: Vec<ProtoIndexField>,
        scope: ProtoQueryScope,
        state: ProtoState,
    ) -> ProtoIndex {
        ProtoIndex {
            name: format!("{USERS_GROUP_PATH}/indexes/1"),
            query_scope: scope as i32,
            api_scope: ApiScope::AnyApi as i32,
            fields,
            state: state as i32,
            density: 0,
            multikey: false,
            shard_count: 0,
            unique: false,
            search_index_options: None,
        }
    }

    fn proto_field(path: &str, value_mode: ValueMode) -> ProtoIndexField {
        ProtoIndexField {
            field_path: path.to_string(),
            value_mode: Some(value_mode),
        }
    }

    /// `pub(crate)` alongside [`listed_index`], for the same reuse reason.
    pub(crate) fn order_field(path: &str, order: ProtoOrder) -> ProtoIndexField {
        proto_field(path, ValueMode::Order(order as i32))
    }

    fn active_ttl_config() -> field::TtlConfig {
        field::TtlConfig {
            state: field::ttl_config::State::Active as i32,
            expiration_offset: None,
        }
    }

    #[test]
    fn declared_composite_index_converts_to_the_create_index_proto_shape() {
        let declared =
            FirestoreCompositeIndex::new(vec![asc_field("country"), desc_field("created_at")])
                .all_descendants();
        let proto = ProtoIndex::try_from(declared).unwrap();
        assert_eq!(proto.query_scope, ProtoQueryScope::CollectionGroup as i32);
        assert_eq!(proto.api_scope, ApiScope::AnyApi as i32);
        assert_eq!(
            proto.fields,
            vec![
                order_field("country", ProtoOrder::Ascending),
                order_field("created_at", ProtoOrder::Descending),
            ]
        );
        assert!(proto.name.is_empty());
    }

    #[test]
    fn declared_override_converts_to_an_explicit_non_inherited_index_config() {
        let field_override = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("tags".to_string()),
            indexes: vec![
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::ArrayContains)
                    .all_descendants(),
            ],
        };
        let config = field::IndexConfig::try_from(field_override).unwrap();
        assert!(!config.uses_ancestor_config);
        assert_eq!(config.indexes.len(), 1);
        assert_eq!(
            config.indexes[0].query_scope,
            ProtoQueryScope::CollectionGroup as i32
        );
        assert_eq!(
            config.indexes[0].fields[0].value_mode,
            Some(ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32))
        );
    }

    #[test]
    fn empty_declaration_against_no_listed_state_plans_nothing() {
        let params = users_params();
        let existing = FirestoreIndexExistingState::default();
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan, FirestoreIndexPlan::default());
    }

    #[test]
    fn missing_index_is_planned_for_creation() {
        let params =
            users_params().with_composite_indexes(vec![FirestoreCompositeIndex::new(vec![
                asc_field("country"),
                desc_field("created_at"),
            ])]);
        let plan = plan_index_changes(&params, &FirestoreIndexListing::default(), Standard, false)
            .unwrap();
        assert_eq!(plan.create_indexes, params.composite_indexes);
        assert!(plan.unchanged.is_empty());
    }

    #[test]
    fn listed_index_with_implied_trailing_name_matches_declared_without_it() {
        let declared =
            FirestoreCompositeIndex::new(vec![asc_field("country"), desc_field("created_at")]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        // A declaration that does not mention __name__ matches regardless of where or in which
        // direction the server listed it - here, trailing and descending.
        let listed = listed_index(
            vec![
                order_field("country", ProtoOrder::Ascending),
                order_field("created_at", ProtoOrder::Descending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(plan.create_indexes.is_empty());
        assert!(plan.kept_undeclared_indexes.is_empty());
    }

    #[test]
    fn default_implied_name_is_ascending_when_the_last_field_is_not_directional() {
        // "a" is descending, but the *last* field ("tags", ArrayContains) is not directional, so
        // Firestore's default places `__name__` ascending. Picking the last *directional* field's
        // direction instead - the bug this pins - would wrongly expect it descending. This only
        // ever matters for the tie-break in `plan_index_changes`, never for whether a listed
        // index matches at all.
        let declared = FirestoreCompositeIndex::new(vec![
            desc_field("a"),
            FirestoreIndexField::new("tags".to_string(), FirestoreIndexFieldMode::ArrayContains),
        ]);
        assert_eq!(
            declared.with_default_implied_name(),
            vec![
                desc_field("a"),
                FirestoreIndexField::new(
                    "tags".to_string(),
                    FirestoreIndexFieldMode::ArrayContains
                ),
                asc_field(IMPLIED_NAME_FIELD),
            ]
        );
    }

    #[test]
    fn declared_index_ending_non_directional_matches_listed_regardless_of_name_direction() {
        // The listed `__name__` here is descending - not Firestore's own default (ascending, per
        // `default_implied_name_is_ascending_when_the_last_field_is_not_directional` above) - and
        // still matches, because a declaration that omits `__name__` ignores it outright rather
        // than checking its direction against a predicted default.
        let declared = FirestoreCompositeIndex::new(vec![
            desc_field("a"),
            FirestoreIndexField::new("tags".to_string(), FirestoreIndexFieldMode::ArrayContains),
        ]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Descending),
                proto_field(
                    "tags",
                    ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32),
                ),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(plan.create_indexes.is_empty());
        assert!(
            plan.kept_undeclared_indexes.is_empty(),
            "the live listed index must not be left eligible for prune"
        );
    }

    #[test]
    fn declared_index_ending_in_vector_matches_listed_with_name_before_the_vector_field() {
        // Unlike a non-vector index, where `__name__` trails, Firestore inserts `__name__ ASC`
        // immediately *before* the terminal vector field, whatever else precedes it.
        let declared = FirestoreCompositeIndex::new(vec![
            desc_field("a"),
            FirestoreIndexField::new(
                "v".to_string(),
                FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig::new(8)),
            ),
        ]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Descending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
                proto_field(
                    "v",
                    ValueMode::VectorConfig(ProtoVectorConfig {
                        dimension: 8,
                        r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
                    }),
                ),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(
            plan.kept_undeclared_indexes.is_empty(),
            "the live listed index must not be left eligible for prune"
        );
    }

    #[test]
    fn scope_mismatch_is_not_a_match() {
        let declared =
            FirestoreCompositeIndex::new(vec![asc_field("country"), desc_field("created_at")])
                .all_descendants();
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("country", ProtoOrder::Ascending),
                order_field("created_at", ProtoOrder::Descending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
            ],
            // Listed as Collection-scoped, declared as AllDescendants: must not match.
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.create_indexes, vec![declared]);
        assert_eq!(plan.kept_undeclared_indexes.len(), 1);
    }

    #[test]
    fn vector_dimension_mismatch_is_not_a_match() {
        let declared = FirestoreCompositeIndex::new(vec![
            asc_field("country"),
            FirestoreIndexField::new(
                "embedding".to_string(),
                FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig::new(768)),
            ),
        ]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("country", ProtoOrder::Ascending),
                proto_field(
                    "embedding",
                    ValueMode::VectorConfig(ProtoVectorConfig {
                        dimension: 256,
                        r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
                    }),
                ),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.create_indexes, vec![declared]);
        assert_eq!(plan.kept_undeclared_indexes.len(), 1);
    }

    #[test]
    fn creating_index_is_classified_pending() {
        let declared = FirestoreCompositeIndex::new(vec![asc_field("a"), asc_field("b")]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Creating,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.pending, vec![declared]);
        assert!(plan.unchanged.is_empty());
    }

    #[test]
    fn needs_repair_index_is_classified_needs_repair_and_never_deleted() {
        let declared = FirestoreCompositeIndex::new(vec![asc_field("a"), asc_field("b")]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::NeedsRepair,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.needs_repair, vec![declared]);
        assert!(plan.kept_undeclared_indexes.is_empty());
    }

    /// A listed field resource for `path` under the fixed placeholder group used throughout this
    /// module's tests. `pub(crate)` alongside [`listed_index`] and [`order_field`], for the same
    /// reuse reason.
    pub(crate) fn field_resource(
        path: &str,
        index_config: Option<field::IndexConfig>,
        ttl_config: Option<field::TtlConfig>,
    ) -> ProtoField {
        ProtoField {
            name: format!("{USERS_GROUP_PATH}/fields/{path}"),
            index_config,
            ttl_config,
        }
    }

    fn single_field_index(scope: ProtoQueryScope, value_mode: ValueMode) -> ProtoIndex {
        ProtoIndex {
            name: String::new(),
            query_scope: scope as i32,
            api_scope: ApiScope::AnyApi as i32,
            fields: vec![ProtoIndexField {
                field_path: String::new(),
                value_mode: Some(value_mode),
            }],
            state: 0,
            density: 0,
            multikey: false,
            shard_count: 0,
            unique: false,
            search_index_options: None,
        }
    }

    #[test]
    fn listed_field_path_keeps_a_backtick_quoted_segment_containing_a_slash() {
        let listed_field = field_resource("`a/b`", None, None);
        let listed = FirestoreListedField::try_from(listed_field).unwrap();
        assert_eq!(listed.field_path, "`a/b`");
    }

    #[test]
    fn listed_field_path_keeps_a_nested_path() {
        let listed_field = field_resource("a.b", None, None);
        let listed = FirestoreListedField::try_from(listed_field).unwrap();
        assert_eq!(listed.field_path, "a.b");
    }

    #[test]
    fn listed_field_path_keeps_the_all_fields_wildcard() {
        let listed_field = field_resource("*", None, None);
        let listed = FirestoreListedField::try_from(listed_field).unwrap();
        assert_eq!(listed.field_path, "*");
    }

    #[test]
    fn listed_field_path_survives_a_database_id_containing_the_word_fields() {
        let name = "projects/p/databases/fields/collectionGroups/users/fields/tags".to_string();
        let listed = FirestoreListedField::try_from(ProtoField {
            name: name.clone(),
            index_config: None,
            ttl_config: None,
        })
        .unwrap();
        assert_eq!(listed.field_path, "tags");
        assert_eq!(listed.name, name);
    }

    #[test]
    fn declared_exempt_matches_listed_empty_override() {
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("bio".to_string()),
            indexes: vec![],
        };
        let params = users_params().with_field_overrides(vec![declared]);
        let listed_field = field_resource(
            "bio",
            Some(field::IndexConfig {
                indexes: vec![],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            None,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(plan.update_fields.is_empty());
        assert!(plan.kept_undeclared_fields.is_empty());
    }

    #[test]
    fn declared_exempt_with_no_listed_override_needs_update() {
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("bio".to_string()),
            indexes: vec![],
        };
        let params = users_params().with_field_overrides(vec![declared.clone()]);
        let existing = FirestoreIndexExistingState::default();
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.update_fields, vec![declared]);
    }

    #[test]
    fn undeclared_override_is_reported() {
        let listed_field = field_resource(
            "legacy",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Ascending as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            None,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(
            plan.kept_undeclared_fields,
            vec![FirestoreListedField::try_from(listed_field).unwrap()]
        );
    }

    #[test]
    fn matching_override_is_unchanged() {
        // The override latestbit lists for `test-childs`, replayed as if it belonged to the owned
        // group, so the real listed shape is what the declaration is matched against.
        let captured = decode_captured_fields(include_str!(
            "testdata/standard-list-fields-overrides-all-groups.json"
        ))
        .into_iter()
        .find(|field| field.name.ends_with("/test-childs/fields/another_string"))
        .expect("the fixture holds the test-childs override");
        let listed_field = ProtoField {
            name: format!("{USERS_GROUP_PATH}/fields/another_string"),
            ..captured
        };
        let ascending = FirestoreIndexFieldMode::Order(FirestoreQueryDirection::Ascending);
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("another_string".to_string()),
            indexes: vec![
                FirestoreFieldOverrideIndex::new(ascending.clone()),
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::Order(
                    FirestoreQueryDirection::Descending,
                )),
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::ArrayContains),
                FirestoreFieldOverrideIndex::new(ascending).all_descendants(),
            ],
        };
        let params = users_params().with_field_overrides(vec![declared.clone()]);
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(
            plan,
            FirestoreIndexPlan {
                unchanged_fields: vec![declared],
                ..Default::default()
            }
        );
    }

    #[test]
    fn declared_override_matching_an_unrecognised_listed_override_is_never_overwritten() {
        // An `Unrecognised` override carries data this crate cannot read (here, an unspecified
        // order); planning an update would overwrite it, discarding configuration the caller has
        // no way to know it is about to lose.
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("tags".to_string()),
            indexes: vec![
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::ArrayContains)
                    .all_descendants(),
            ],
        };
        let params = users_params().with_field_overrides(vec![declared]);
        let listed_field = field_resource(
            "tags",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Unspecified as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            None,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(
            plan.update_fields.is_empty(),
            "a write must never be planned over configuration this crate cannot read"
        );
        assert_eq!(plan.unrecognised.len(), 1);
        assert_eq!(plan.unrecognised[0].name, listed_field.name);
    }

    #[test]
    fn declared_override_matching_a_reverting_listed_value_is_pending_not_unchanged() {
        // The listed value equals the declaration, but Firestore is already reverting it; writing
        // now would race that in-flight change, and once it completes the field will no longer
        // carry this override at all.
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("tags".to_string()),
            indexes: vec![
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::ArrayContains)
                    .all_descendants(),
            ],
        };
        let params = users_params().with_field_overrides(vec![declared]);
        let listed_field = field_resource(
            "tags",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::CollectionGroup,
                    ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: true,
            }),
            None,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(
            plan.update_fields.is_empty(),
            "a write must never be planned over an in-flight revert"
        );
        assert_eq!(
            plan.reverting_fields,
            vec![FirestoreListedField::try_from(listed_field).unwrap()]
        );
    }

    #[test]
    fn ttl_field_with_no_listed_config_is_enabled() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let plan = plan_index_changes(&params, &FirestoreIndexListing::default(), Standard, false)
            .unwrap();
        assert_eq!(plan.enable_ttl, vec!["expires_at".to_string()]);
    }

    #[test]
    fn declared_ttl_field_with_unrecognised_listed_state_is_report_only() {
        // Report-only, the same as any other unrecognised item: planning an enable here would
        // overwrite a server-side TTL state this crate does not understand.
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource(
            "expires_at",
            None,
            Some(field::TtlConfig {
                state: field::ttl_config::State::Unspecified as i32,
                expiration_offset: None,
            }),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(
            plan.enable_ttl.is_empty(),
            "an unrecognised listed TTL state must never be planned for enabling"
        );
        assert!(plan.pending_ttl.is_empty());
        assert!(plan.needs_repair_ttl.is_empty());
        assert_eq!(plan.unrecognised.len(), 1);
        assert_eq!(plan.unrecognised[0].name, listed_field.name);
    }

    #[test]
    fn ttl_field_already_configured_needs_no_change() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource("expires_at", None, Some(active_ttl_config()));
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(plan.enable_ttl.is_empty());
    }

    #[test]
    fn ttl_field_already_active_is_classified_unchanged_ttl() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource("expires_at", None, Some(active_ttl_config()));
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged_ttl, vec!["expires_at".to_string()]);
    }

    #[test]
    fn undeclared_ttl_field_is_reported() {
        let listed_field = field_resource("legacy_expiry", None, Some(active_ttl_config()));
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(
            plan.kept_undeclared_ttl,
            vec![FirestoreListedField::try_from(listed_field).unwrap()]
        );
    }

    #[test]
    fn a_declaration_without_a_density_matches_a_listed_index_of_any_density() {
        use FirestoreIndexDensity::{Dense, SparseAll, SparseAny};
        let declared = FirestoreCompositeIndex::new(vec![asc_field("a"), asc_field("b")]);

        for edition in [Standard, FirestoreDatabaseEdition::Enterprise] {
            for density in [SparseAll, SparseAny, Dense] {
                let listed = declared.clone().density(density);
                assert!(
                    composite_index_matches(&declared, &listed, edition),
                    "{edition:?} {density:?}"
                );
            }
            let declared_dense = declared.clone().density(Dense);
            assert!(!composite_index_matches(
                &declared_dense,
                &declared.clone().density(SparseAll),
                edition
            ));
        }
    }

    #[test]
    fn enabling_a_second_ttl_field_is_refused_unless_pruning_disables_the_first() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let existing: FirestoreIndexListing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![field_resource(
                "legacy_expiry",
                None,
                Some(active_ttl_config()),
            )],
        }
        .into();

        let err = plan_index_changes(&params, &existing, Standard, false).unwrap_err();
        assert!(is_invalid_parameter(&err, "ttl_fields"), "{err:?}");

        let pruning = plan_index_changes(&params, &existing, Standard, true).unwrap();
        assert_eq!(pruning.enable_ttl, vec!["expires_at".to_string()]);
        assert_eq!(pruning.disable_ttl.len(), 1);
    }

    #[test]
    fn vector_dimension_above_i32_range_is_rejected() {
        let field = FirestoreIndexField::new(
            "embedding".to_string(),
            FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig::new(u32::MAX)),
        );
        let err = ProtoIndexField::try_from(field).unwrap_err();
        assert!(matches!(err, FirestoreError::InvalidParametersError(_)));
    }

    #[test]
    fn negative_listed_vector_dimension_is_rejected() {
        let mode = ValueMode::VectorConfig(ProtoVectorConfig {
            dimension: -1,
            r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
        });
        let err = FirestoreIndexFieldMode::try_from(mode).unwrap_err();
        assert!(matches!(err, FirestoreError::InvalidParametersError(_)));
    }

    #[test]
    fn mongodb_compat_listed_index_is_unrecognised_and_never_pruned() {
        let mut listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        listed.api_scope = ApiScope::MongodbCompatibleApi as i32;
        listed.name =
            "projects/fake-firestore/databases/(default)/collectionGroups/users/indexes/9"
                .to_string();
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed.clone()],
            fields: vec![],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unrecognised.len(), 1);
        assert_eq!(plan.unrecognised[0].name, listed.name);
        assert!(plan.kept_undeclared_indexes.is_empty());
        // The reason must describe the listed data, not read as a client parameter error.
        assert_eq!(
            plan.unrecognised[0].reason,
            "API scope MONGODB_COMPATIBLE_API is not supported"
        );
        assert!(!plan.unrecognised[0].reason.contains("Invalid parameters"));
    }

    #[test]
    fn field_with_unspecified_ttl_state_is_unrecognised_and_never_pruned() {
        let listed_field = field_resource(
            "legacy_expiry",
            None,
            Some(field::TtlConfig {
                state: field::ttl_config::State::Unspecified as i32,
                expiration_offset: None,
            }),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field.clone()],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unrecognised.len(), 1);
        assert_eq!(plan.unrecognised[0].name, listed_field.name);
        assert!(plan.kept_undeclared_ttl.is_empty());
    }

    #[test]
    fn lone_vector_composite_index_matches_listed_with_name_before_the_vector_field() {
        // A lone-vector index lists as `[__name__ ASC, <vector field>]`, not
        // `[<vector field>, __name__ ASC]`.
        let declared = FirestoreCompositeIndex::new(vec![FirestoreIndexField::new(
            "embedding".to_string(),
            FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig::new(8)),
        )]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
                proto_field(
                    "embedding",
                    ValueMode::VectorConfig(ProtoVectorConfig {
                        dimension: 8,
                        r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
                    }),
                ),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(
            plan.kept_undeclared_indexes.is_empty(),
            "the live listed index must not be left eligible for prune"
        );
    }

    #[test]
    fn name_field_in_a_non_trailing_non_vector_position_is_not_ignored() {
        // Firestore never places an implicit __name__ mid-index - only trailing for an ordinary
        // index, or just before a terminal vector field. A listed index with it anywhere else is
        // simply a different index from a declaration that omits __name__, not a match.
        let declared = FirestoreCompositeIndex::new(vec![asc_field("a"), asc_field("b")]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
                order_field("b", ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.create_indexes, vec![declared]);
        assert_eq!(
            plan.kept_undeclared_indexes.len(),
            1,
            "the mid-index __name__ makes this a different index, not a duplicate of the declared one"
        );
    }

    #[test]
    fn vector_index_with_two_prefix_fields_matches_name_before_the_vector_field() {
        let declared = FirestoreCompositeIndex::new(vec![
            asc_field("a"),
            desc_field("b"),
            FirestoreIndexField::new(
                "v".to_string(),
                FirestoreIndexFieldMode::Vector(FirestoreVectorIndexConfig::new(8)),
            ),
        ]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Descending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
                proto_field(
                    "v",
                    ValueMode::VectorConfig(ProtoVectorConfig {
                        dimension: 8,
                        r#type: Some(vector_config::Type::Flat(vector_config::FlatIndex {})),
                    }),
                ),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(plan.kept_undeclared_indexes.is_empty());
    }

    #[test]
    fn explicit_name_declaration_does_not_match_a_different_listed_direction() {
        // Once a declaration states `__name__` itself, it is compared exactly like any other
        // field - direction included - rather than ignored.
        let declared =
            FirestoreCompositeIndex::new(vec![asc_field("a"), desc_field(IMPLIED_NAME_FIELD)]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.create_indexes, vec![declared]);
        assert_eq!(
            plan.kept_undeclared_indexes.len(),
            1,
            "the listed index does not match this declaration and stays eligible for prune"
        );
    }

    #[test]
    fn several_listed_indexes_matching_one_declaration_tie_break_on_the_default_name() {
        // Two listed indexes differ only in their `__name__` direction - a leftover duplicate
        // from an earlier creation, say. Both match the declaration once `__name__` is ignored,
        // so the tie-break picks the one shaped like Firestore's own default (trailing ascending,
        // since the last declared field, "tags", is not directional) and leaves the other
        // eligible for `prune_undeclared()`.
        let declared = FirestoreCompositeIndex::new(vec![
            desc_field("a"),
            FirestoreIndexField::new("tags".to_string(), FirestoreIndexFieldMode::ArrayContains),
        ]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let default_shaped = ProtoIndex {
            name:
                "projects/fake-firestore/databases/(default)/collectionGroups/users/indexes/default"
                    .to_string(),
            ..listed_index(
                vec![
                    order_field("a", ProtoOrder::Descending),
                    proto_field(
                        "tags",
                        ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32),
                    ),
                    order_field(IMPLIED_NAME_FIELD, ProtoOrder::Ascending),
                ],
                ProtoQueryScope::Collection,
                ProtoState::Ready,
            )
        };
        let non_default_duplicate = ProtoIndex {
            name: "projects/fake-firestore/databases/(default)/collectionGroups/users/indexes/duplicate"
                .to_string(),
            ..listed_index(
                vec![
                    order_field("a", ProtoOrder::Descending),
                    proto_field(
                        "tags",
                        ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32),
                    ),
                    order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
                ],
                ProtoQueryScope::Collection,
                ProtoState::Ready,
            )
        };
        let existing = FirestoreIndexExistingState {
            indexes: vec![non_default_duplicate.clone(), default_shaped.clone()],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unchanged, vec![declared]);
        assert!(plan.create_indexes.is_empty());
        assert_eq!(plan.kept_undeclared_indexes.len(), 1);
        assert_eq!(
            plan.kept_undeclared_indexes[0].name,
            non_default_duplicate.name
        );
    }

    #[test]
    fn field_with_inherited_index_config_is_not_an_override_to_revert() {
        let listed_field = field_resource(
            "created_at",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Ascending as i32),
                )],
                uses_ancestor_config: true,
                ancestor_field:
                    "projects/fake-firestore/databases/(default)/collectionGroups/__default__/fields/*"
                        .to_string(),
                reverting: false,
            }),
            Some(active_ttl_config()),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert!(
            plan.kept_undeclared_fields.is_empty(),
            "an inherited index config is not an explicit override to prune"
        );
        assert_eq!(
            plan.kept_undeclared_ttl.len(),
            1,
            "the TTL half converts independently of the inherited index config"
        );
    }

    #[test]
    fn reverting_override_is_not_planned_for_revert_again() {
        let listed_field = field_resource(
            "legacy",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Ascending as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: true,
            }),
            None,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert!(
            plan.kept_undeclared_fields.is_empty(),
            "a field already reverting must not be planned for another revert"
        );
    }

    #[test]
    fn unspecified_index_state_is_unrecognised_and_never_treated_as_ready() {
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Unspecified,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed.clone()],
            fields: vec![],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unrecognised.len(), 1);
        assert_eq!(plan.unrecognised[0].name, listed.name);
        assert!(plan.kept_undeclared_indexes.is_empty());
    }

    #[test]
    fn unknown_index_state_value_is_unrecognised() {
        let mut listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        listed.state = 99;
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.unrecognised.len(), 1);
    }

    #[test]
    fn unspecified_array_config_is_rejected() {
        let mode = ValueMode::ArrayConfig(ProtoArrayConfig::Unspecified as i32);
        let err = FirestoreIndexFieldMode::try_from(mode).unwrap_err();
        assert!(matches!(err, FirestoreError::InvalidParametersError(_)));
    }

    #[test]
    fn unknown_array_config_value_is_rejected() {
        let mode = ValueMode::ArrayConfig(7);
        let err = FirestoreIndexFieldMode::try_from(mode).unwrap_err();
        assert!(matches!(err, FirestoreError::InvalidParametersError(_)));
    }

    #[test]
    fn valid_override_survives_an_unrecognised_ttl_half() {
        let declared = FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field("tags".to_string()),
            indexes: vec![
                FirestoreFieldOverrideIndex::new(FirestoreIndexFieldMode::ArrayContains)
                    .all_descendants(),
            ],
        };
        let params = users_params().with_field_overrides(vec![declared]);
        let listed_field = field_resource(
            "tags",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::CollectionGroup,
                    ValueMode::ArrayConfig(ProtoArrayConfig::Contains as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            Some(field::TtlConfig {
                state: field::ttl_config::State::Unspecified as i32,
                expiration_offset: None,
            }),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(
            plan.update_fields.is_empty(),
            "the valid override half must still be matched"
        );
        assert_eq!(
            plan.unrecognised.len(),
            1,
            "only the bad TTL half is reported"
        );
    }

    #[test]
    fn valid_ttl_survives_an_unrecognised_override_half() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource(
            "expires_at",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Unspecified as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            Some(active_ttl_config()),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert!(
            plan.enable_ttl.is_empty(),
            "the valid TTL half must still be matched"
        );
        assert_eq!(
            plan.unrecognised.len(),
            1,
            "only the bad override half is reported"
        );
    }

    #[test]
    fn declared_ttl_field_still_creating_is_classified_pending() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource(
            "expires_at",
            None,
            Some(field::TtlConfig {
                state: field::ttl_config::State::Creating as i32,
                expiration_offset: None,
            }),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.pending_ttl, vec!["expires_at".to_string()]);
        assert!(plan.enable_ttl.is_empty());
    }

    #[test]
    fn declared_ttl_field_needing_repair_is_classified_needs_repair() {
        let params = users_params().with_ttl_fields(vec!["expires_at".to_string()]);
        let listed_field = field_resource(
            "expires_at",
            None,
            Some(field::TtlConfig {
                state: field::ttl_config::State::NeedsRepair as i32,
                expiration_offset: None,
            }),
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![listed_field],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.needs_repair_ttl, vec!["expires_at".to_string()]);
        assert!(plan.enable_ttl.is_empty());
    }

    #[test]
    fn undeclared_needs_repair_index_is_pruned_like_any_other_undeclared_index() {
        // Only a *declared* NEEDS_REPAIR match is left alone (see `needs_repair_index_is_
        // classified_needs_repair_and_never_deleted` above); an undeclared one is pruned like any
        // other undeclared index.
        let listed = listed_index(
            vec![
                order_field("a", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Ascending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::NeedsRepair,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed.clone()],
            fields: vec![],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, false).unwrap();
        assert_eq!(plan.kept_undeclared_indexes.len(), 1);
        assert_eq!(plan.kept_undeclared_indexes[0].name, listed.name);
    }

    #[test]
    fn validation_runs_inside_plan_index_changes_too() {
        // `FirestoreIndexSupport` implementations call `plan_index_changes` directly; this
        // pins that it validates `params` itself rather than trusting a caller to have done so
        // already.
        let params =
            users_params().with_composite_indexes(vec![FirestoreCompositeIndex::new(vec![])]);
        let err = plan_index_changes(&params, &FirestoreIndexListing::default(), Standard, false)
            .unwrap_err();
        assert!(is_invalid_parameter(&err, "composite_indexes"), "{err:?}");
    }

    fn exempt_listed_config() -> field::IndexConfig {
        field::IndexConfig {
            indexes: vec![],
            uses_ancestor_config: false,
            ancestor_field: String::new(),
            reverting: false,
        }
    }

    fn exempt_declared(path: &str) -> FirestoreFieldOverride {
        FirestoreFieldOverride {
            target: FirestoreFieldOverrideTarget::Field(path.to_string()),
            indexes: vec![],
        }
    }

    #[test]
    fn a_listed_override_quoted_differently_from_its_declaration_is_the_same_field() {
        for (declared, listed) in [("bio", "`bio`"), ("`bio`", "bio"), ("a.`b`", "`a`.b")] {
            let params = users_params().with_field_overrides(vec![exempt_declared(declared)]);
            let existing = FirestoreIndexExistingState {
                indexes: vec![],
                fields: vec![field_resource(listed, Some(exempt_listed_config()), None)],
            };
            let plan = plan_index_changes(&params, &existing.into(), Standard, true).unwrap();
            assert!(
                plan.update_fields.is_empty(),
                "declared {declared} against listed {listed}: {plan}"
            );
            assert!(
                plan.revert_fields.is_empty(),
                "declared {declared} against listed {listed}: {plan}"
            );
        }
    }

    #[test]
    fn a_listed_ttl_field_quoted_differently_from_its_declaration_is_the_same_field() {
        for (declared, listed) in [
            ("expires_at", "`expires_at`"),
            ("`expires_at`", "expires_at"),
        ] {
            let params = users_params().with_ttl_fields(vec![declared.to_string()]);
            let existing = FirestoreIndexExistingState {
                indexes: vec![],
                fields: vec![field_resource(listed, None, Some(active_ttl_config()))],
            };
            let plan = plan_index_changes(&params, &existing.into(), Standard, true).unwrap();
            assert_eq!(plan.unchanged_ttl, vec![declared.to_string()], "{plan}");
            assert!(plan.enable_ttl.is_empty(), "{plan}");
            assert!(plan.disable_ttl.is_empty(), "{plan}");
        }
    }

    #[test]
    fn a_listed_index_field_quoted_differently_from_its_declaration_is_the_same_field() {
        let declared = FirestoreCompositeIndex::new(vec![asc_field("a"), desc_field("`b`")]);
        let params = users_params().with_composite_indexes(vec![declared.clone()]);
        let listed = listed_index(
            vec![
                order_field("`a`", ProtoOrder::Ascending),
                order_field("b", ProtoOrder::Descending),
                order_field(IMPLIED_NAME_FIELD, ProtoOrder::Descending),
            ],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        let existing = FirestoreIndexExistingState {
            indexes: vec![listed],
            fields: vec![],
        };
        let plan = plan_index_changes(&params, &existing.into(), Standard, true).unwrap();
        assert_eq!(plan.unchanged, vec![declared], "{plan}");
        assert!(plan.create_indexes.is_empty(), "{plan}");
        assert!(plan.delete_indexes.is_empty(), "{plan}");
    }

    #[test]
    fn an_unrecognised_listed_item_carries_its_collection_group() {
        let mut unrecognised_index = listed_index(
            vec![order_field("a", ProtoOrder::Ascending)],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        unrecognised_index.api_scope = ApiScope::MongodbCompatibleApi as i32;
        unrecognised_index.name =
            "projects/p/databases/(default)/collectionGroups/users/indexes/9".to_string();
        let unrecognised_field = ProtoField {
            name: "projects/p/databases/(default)/collectionGroups/orders/fields/note".to_string(),
            index_config: Some(exempt_listed_config()),
            ttl_config: Some(field::TtlConfig {
                state: field::ttl_config::State::Unspecified as i32,
                expiration_offset: None,
            }),
        };
        let unplaced_field = ProtoField {
            name: "projects/p/databases/d/somethingElse/x".to_string(),
            index_config: Some(exempt_listed_config()),
            ttl_config: None,
        };
        let listing = FirestoreIndexListing::from(FirestoreIndexExistingState {
            indexes: vec![unrecognised_index],
            fields: vec![unplaced_field],
        });
        let groups: Vec<_> = listing
            .unrecognised
            .iter()
            .map(|item| item.collection_group.clone())
            .collect();
        assert_eq!(
            groups,
            vec![None, Some(FirestoreCollectionId::from_static("users"))]
        );

        let plan = plan_index_changes(
            &users_params(),
            &FirestoreIndexExistingState {
                indexes: vec![],
                fields: vec![unrecognised_field],
            }
            .into(),
            Standard,
            false,
        )
        .unwrap();
        assert_eq!(
            plan.unrecognised[0].collection_group,
            Some(FirestoreCollectionId::from_static("orders"))
        );
    }

    #[test]
    fn unrecognised_items_yield_listed_items_then_unrecognised_field_halves() {
        let mut unrecognised_index = listed_index(
            vec![order_field("a", ProtoOrder::Ascending)],
            ProtoQueryScope::Collection,
            ProtoState::Ready,
        );
        unrecognised_index.api_scope = ApiScope::MongodbCompatibleApi as i32;
        unrecognised_index.name =
            "projects/p/databases/(default)/collectionGroups/orders/indexes/9".to_string();
        let field_with_unrecognised_override = field_resource(
            "tags",
            Some(field::IndexConfig {
                indexes: vec![single_field_index(
                    ProtoQueryScope::Collection,
                    ValueMode::Order(ProtoOrder::Unspecified as i32),
                )],
                uses_ancestor_config: false,
                ancestor_field: String::new(),
                reverting: false,
            }),
            None,
        );
        let listing = FirestoreIndexListing::from(FirestoreIndexExistingState {
            indexes: vec![unrecognised_index.clone()],
            fields: vec![field_with_unrecognised_override.clone()],
        });
        assert_eq!(listing.unrecognised.len(), 1);

        let items: Vec<_> = listing
            .unrecognised_items()
            .map(|item| (item.name, item.collection_group))
            .collect();

        assert_eq!(
            items,
            vec![
                (
                    unrecognised_index.name.clone(),
                    Some(FirestoreCollectionId::from_static("orders"))
                ),
                (
                    field_with_unrecognised_override.name.clone(),
                    Some(FirestoreCollectionId::from_static("users"))
                ),
            ]
        );
    }

    #[test]
    fn a_listed_field_whose_name_is_not_a_field_resource_is_unrecognised() {
        let existing = FirestoreIndexExistingState {
            indexes: vec![],
            fields: vec![ProtoField {
                name: "projects/p/databases/d/somethingElse/x".to_string(),
                index_config: Some(exempt_listed_config()),
                ttl_config: None,
            }],
        };
        let plan = plan_index_changes(&users_params(), &existing.into(), Standard, true).unwrap();
        assert_eq!(plan.unrecognised.len(), 1, "{plan}");
        assert!(plan.revert_fields.is_empty(), "{plan}");
    }
}

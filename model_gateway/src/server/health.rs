//! Liveness, readiness, and health endpoints: O(1) event-maintained readiness
//! state and an optional isolated probe listener. Not k8s-specific, though
//! Kubernetes is the motivating consumer.
//!
//! # Why this exists (#1694)
//!
//! `/readiness` used to scan the whole fleet on every probe (`get_all()`
//! Arc-clones every worker plus a tokenizer lookup per gRPC worker —
//! O(workers) per probe), and all probes were ordinary tasks on the request
//! runtime behind the full middleware stack. Under reactor starvation at fleet
//! scale, probe latency spiked past the caller's timeout (e.g. a kubelet
//! liveness deadline) and pods were killed while perfectly able to serve.
//!
//! Two countermeasures, both additive:
//!
//! 1. **O(1) readiness reads.** A background maintainer task derives the
//!    readiness decision from `WorkerRegistry` state and publishes it as a
//!    [`ReadinessSnapshot`] behind an [`ArcSwap`]. Probe handlers load the
//!    snapshot (one atomic pointer load) and never touch the registry. The
//!    maintainer recomputes on every `WorkerEvent` (bursts coalesced) and on
//!    a short checkpoint interval. Every status write on a registered worker
//!    goes through `WorkerRegistry::transition_under_lock` and emits
//!    `StatusChanged` (`ActivateWorkersStep`, the worker manager's health
//!    state machine, the mesh inbound refresh in
//!    `WorkerRegistry::on_remote_worker_state`), so the checkpoint covers
//!    what no event carries: tokenizer registrations and removals. (A
//!    lagged broadcast recomputes in the event arm itself.)
//!
//! 2. **Dedicated probe listener.** When `--health-check-port` (config
//!    `health_check_port`) is set, `/liveness`, `/readiness`, and `/health`
//!    are *also* served on that port by a minimal router with no middleware,
//!    running on a current-thread tokio runtime driven by its own OS thread
//!    (the `build_in_runtime` pattern), so probes cannot be starved by the
//!    request runtime. The routes always remain on the main listener too;
//!    point the orchestrator's probes at the dedicated port. Unset means no
//!    extra listener. The listener is plain HTTP and serves until process
//!    exit, so probes stay answerable through the entire drain window.
//!
//! # The per-model section
//!
//! Both readiness bodies carry `models`: one entry per served model with the
//! gateway's own predicates applied to that model's workers (`ready`, a
//! `reason` when it is not, its healthy and registered worker counts), so a
//! rollout or a traffic switch can ask about one model from the same probe
//! while the status keeps answering for the gateway as a whole. A model whose
//! last worker left is no longer listed.
//!
//! Under encode-prefill-decode, a model with an encode worker is ready only
//! when its admitted workers hold a compatible encode-prefill-decode pipeline
//! (`no_compatible_epd_pipeline` otherwise), while a model without an encode
//! worker must still hold a compatible admitted prefill/decode pair. Pipelines
//! and pairs are judged under the pairing mode, the shed word, the model's
//! prefill load weighting, and the engine vs. classic encoder overload
//! fallback in force, read where placement reads them: a policy spec's own
//! where the gateway runs one, else the gateway's own settings.
//!
//! At the gateway level, encode-prefill-decode stays ready (`200 OK`) in
//! degraded `"text_only"` mode whenever healthy prefill and decode pools meet
//! their configured thresholds and at least one model holds a compatible
//! admitted prefill/decode pair, even when no healthy compatible encode
//! pipeline is available. Plain-text requests continue to be served on prefill
//! and decode while multimodal requests return `503`.
//!
//! # Drain semantics
//!
//! Once graceful shutdown begins (`InFlightRequestTracker::begin_drain`),
//! `/readiness` reports `503` with reason `"draining"` on **both** listeners
//! while `/liveness` and `/health` keep returning `200`, so the load balancer
//! or orchestrator stops routing new connections during the
//! endpoint-propagation window without restarting the process.
//!
//! A listener's failure with no shutdown signal takes the gateway down and
//! sets the same flag. From then on only the dedicated probe listener still
//! accepts connections, so a new probe is answered there alone:
//! `/readiness` with the same `503`, until the process exits.
//!
//! # Under a controller
//!
//! A gateway under a controller (`--grand-central-address`) serves the
//! controller's worker list. Until its follower has taken a first snapshot
//! of that list whole, `/readiness` reports `503` on both listeners, with a
//! reason that names the option. The drain's `503` comes first. From then
//! on the registry holds the list, and readiness is derived from it as on
//! any gateway. It stays so while the controller is away: the gateway keeps
//! the list it last followed.

use std::{
    borrow::Cow,
    net::SocketAddr,
    sync::{Arc, Weak},
    time::Duration,
};

use arc_swap::ArcSwap;
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use llm_tokenizer::TokenizerRegistry;
use openai_protocol::{
    worker::{MmProcessingMode, WorkerStatus},
    UNKNOWN_MODEL_ID,
};
use serde::Serialize;
use serde_json::json;
use smg_grand_central::engine::InProcess;
use smg_worker::{
    identity::basic::{ConnectionMode, Worker, WorkerType},
    labels,
    pd::{
        encode::{self, EncodeHandoff},
        prepared_input,
    },
    registry::event::WorkerEvent,
};
use tokio::{
    sync::broadcast::{
        error::{RecvError, TryRecvError},
        Receiver,
    },
    task::JoinHandle,
};
use tracing::{debug, error, info, warn};

use crate::{
    app_context::ListFollower,
    config::{
        bind_socket_addr,
        types::{PdPairingMode, PolicyConfig},
        ReadinessRoleConfig, RouterConfig, RoutingMode,
    },
    middleware::ProbeResponse,
    observability::inflight_tracker::InFlightRequestTracker,
    policies::PolicyRegistry,
    routers::{
        common::{
            pair_index::PdWire,
            snapshot::{RoutingPool, WorkerRegistry, WorkerRegistryExt},
        },
        grpc::{
            common::stages::encoder_feeds,
            multimodal::{encoder_takes_ref_handoff, mm_settings, models_without_media_processing},
        },
    },
    server::{connection_timeouts::ConnectionTimeouts, http_acceptor},
};

/// How often the maintainer re-derives readiness from the registry even
/// without worker events. This bounds the staleness of what no event
/// carries (tokenizer registrations and removals, and the pairing, shed, and
/// prefill load-weighting words in force) and is deliberately shorter than
/// the metrics collectors' 3s checkpoint: readiness gates traffic, so a flip
/// should land within one probe interval.
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(1);

/// The reason `/readiness` gives while a gateway under a controller has
/// taken no first snapshot of the controller's worker list.
pub(crate) const NO_LIST_FROM_THE_CONTROLLER: &str =
    "no worker list from the controller yet (--grand-central-address)";

/// The reason `/readiness` gives while the engine waits for a first count
/// of gateways.
pub(crate) const NO_COUNT_OF_GATEWAYS: &str =
    "no count of gateways yet for `share: auto` (the mesh, --router-selector or the controller)";

/// Degraded readiness mode reported in `/readiness` when an EPD gateway has
/// healthy prefill and decode capacity to serve plain-text requests but lacks
/// a healthy compatible encode pipeline for multimodal requests.
pub(crate) const DEGRADED_MODE_TEXT_ONLY: &str = "text_only";

/// Result of one readiness evaluation. Field semantics are identical to the
/// values the `/readiness` handler used to compute inline per probe.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadinessSnapshot {
    /// Per-mode worker capacity: any healthy worker in IGW/single-pool modes,
    /// or the required prefill/decode pipeline roles meeting their configured
    /// thresholds in PD/EPD.
    pub workers_ready: bool,
    /// Tokenizer-autoload gate: every healthy gRPC/ZMQ worker's tokenizer is
    /// registered (`true` when autoload is disabled — the gateway does not
    /// manage tokenizers at all then).
    pub tokenizers_ready: bool,
    /// Degraded serving mode when the gateway stays ready without full EPD
    /// encode capacity (such as `DEGRADED_MODE_TEXT_ONLY`); `None` when
    /// serving at full capacity or when not ready.
    pub degraded_mode: Option<&'static str>,
    /// Number of healthy workers (reported in the ready response body).
    pub healthy_workers: usize,
    /// Total number of registered workers (reported in the ready response
    /// body).
    pub total_workers: usize,
    /// Models whose requests that forward media references worker-side media
    /// placement (`--mm-processing worker`) cannot serve: a worker of the model
    /// reports a vision encoder and no worker of it processes media references
    /// (`multimodal::models_without_media_processing`, over every registered
    /// worker: the capability is configuration, not health). Every such
    /// request is refused `no_media_ref_capable_worker`; the ready body names
    /// the models (and the change is logged once) rather than holding
    /// readiness, since the router still serves the model's text requests
    /// and every other model, and a probe that failed would take all of them
    /// out of rotation. Empty under the other placements.
    pub models_without_media_processing: Vec<String>,
    /// Per-role capacity details for PD/EPD modes.
    pub roles: Option<ReadinessRolesSnapshot>,
    /// One entry per served model, sorted by id: the gateway's predicates
    /// above applied to the model's own workers (reported in both bodies).
    pub models: Vec<ModelReadiness>,
}

/// One served model's readiness, the `models` section of the `/readiness`
/// body. The same predicates the gateway-level decision reads, over the
/// workers of this model alone: a Ready worker (one per role the PD/EPD mode
/// needs; the fleet-level thresholds stay the gateway's), then the tokenizer
/// of every healthy worker on the gRPC pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelReadiness {
    pub model: String,
    pub ready: bool,
    /// Why the model is not ready (`no_healthy_worker`, `draining` when every
    /// worker of it drains, `no_healthy_prefill_worker` and its encode and
    /// decode siblings, `no_compatible_epd_pipeline`, `tokenizer_not_ready`);
    /// absent on a ready model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'static str>,
    pub healthy_workers: usize,
    pub total_workers: usize,
}

impl ModelReadiness {
    /// The entry for `model` from its workers (at least one: a model with
    /// none is not served and gets no entry), under the gateway's mode and
    /// tokenizer rule.
    ///
    /// `placement` holds the active pairing, overload-shed, and prefill
    /// load-affinity words that pair placement reads
    /// ([`PolicyRegistry::pd_pairing_mode`],
    /// [`WorkerRegistry::overload_shed_enabled`], and
    /// `LoadBalancingPolicy::balances_load_against_affinity`), plus whether
    /// Grand Central places requests (`engine_decides`, from
    /// `policies.engine().is_some()` or [`RouterConfig::engine_decides`]),
    /// which prevents lifting an overloaded encoder beside an open one. A
    /// prepared-input pipeline or text pair is judged under them, so a model
    /// reads ready where its pairs are placed. For the first three words,
    /// with no policy spec they are the gateway's own settings, and under a
    /// spec they are the spec's own; `engine_decides` depends on whether a
    /// policy engine is attached.
    fn derive(
        model: String,
        workers: &[Arc<dyn Worker>],
        router_config: &RouterConfig,
        placement: EpdPlacementPolicy,
        gc_engine: Option<&'static InProcess>,
        tokenizer_registered: &impl Fn(&str) -> bool,
    ) -> Self {
        let healthy_of = |role: Option<WorkerType>| {
            workers
                .iter()
                .filter(|worker| {
                    worker.is_healthy() && role.is_none_or(|role| *worker.worker_type() == role)
                })
                .count()
        };
        let healthy_workers = healthy_of(None);
        // The roles the mode needs a healthy worker of, with the reason a
        // model that lacks one reports. Under encode-prefill-decode the
        // encode role is asked of a model that has an encode worker
        // registered: routing asks for one only when a request carries
        // media, so a text-only model on that pipeline serves all of its
        // traffic on prefill and decode alone, and a model whose encode
        // pool is down still serves its text requests but is not whole.
        const PREFILL: (WorkerType, &str) = (WorkerType::Prefill, "no_healthy_prefill_worker");
        const DECODE: (WorkerType, &str) = (WorkerType::Decode, "no_healthy_decode_worker");
        const ENCODE: (WorkerType, &str) = (WorkerType::Encode, "no_healthy_encode_worker");
        let has_encode_worker = || {
            workers
                .iter()
                .any(|worker| *worker.worker_type() == WorkerType::Encode)
        };
        let roles_needed: &[(WorkerType, &'static str)] = match &router_config.mode {
            RoutingMode::PrefillDecode { .. } => &[PREFILL, DECODE],
            RoutingMode::EncodePrefillDecode { .. } if has_encode_worker() => {
                &[ENCODE, PREFILL, DECODE]
            }
            RoutingMode::EncodePrefillDecode { .. } => &[PREFILL, DECODE],
            RoutingMode::Regular { .. }
            | RoutingMode::OpenAI { .. }
            | RoutingMode::Anthropic { .. }
            | RoutingMode::Gemini { .. } => &[],
        };
        let reason = if healthy_workers == 0 {
            if workers
                .iter()
                .all(|worker| worker.status() == WorkerStatus::Draining)
            {
                Some("draining")
            } else {
                Some("no_healthy_worker")
            }
        } else if let Some((_, lacking)) = roles_needed
            .iter()
            .find(|(role, _)| healthy_of(Some(*role)) == 0)
        {
            Some(*lacking)
        } else if matches!(router_config.mode, RoutingMode::EncodePrefillDecode { .. })
            && !epd_pipeline_or_text_ready(
                router_config.is_sglang_epd(),
                has_encode_worker(),
                workers,
                EpdPolicyContext {
                    model: &model,
                    placement,
                    engine: gc_engine,
                },
            )
        {
            Some("no_compatible_epd_pipeline")
        } else if !router_config.disable_tokenizer_autoload
            && !workers
                .iter()
                .filter(|worker| {
                    worker.is_healthy() && worker.connection_mode().uses_grpc_pipeline()
                })
                .all(|worker| tokenizer_registered(worker.model_id()))
        {
            Some("tokenizer_not_ready")
        } else {
            None
        };
        Self {
            model,
            ready: reason.is_none(),
            reason,
            healthy_workers,
            total_workers: workers.len(),
        }
    }
}

/// Cached readiness evaluation for one pipeline role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReadinessRoleSnapshot {
    #[serde(rename = "healthy")]
    pub healthy_workers: usize,
    #[serde(rename = "registered")]
    pub registered_workers: usize,
    #[serde(rename = "expected", skip_serializing_if = "Option::is_none")]
    pub expected_workers: Option<usize>,
    #[serde(rename = "minimum")]
    pub min_healthy_workers: usize,
    #[serde(rename = "minimum_percent", skip_serializing_if = "Option::is_none")]
    pub min_healthy_percent: Option<u8>,
    #[serde(rename = "required")]
    pub required_workers: usize,
    pub ready: bool,
}

/// Role snapshots included in PD/EPD readiness responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReadinessRolesSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encode: Option<ReadinessRoleSnapshot>,
    pub prefill: ReadinessRoleSnapshot,
    pub decode: ReadinessRoleSnapshot,
}

/// Shared O(1) probe state: the cached readiness snapshot plus the drain
/// flag. Handlers on the main listener and on the dedicated probe listener
/// read the same instance.
pub struct ProbeState {
    readiness: ArcSwap<ReadinessSnapshot>,
    inflight_tracker: Arc<InFlightRequestTracker>,
    /// The follower of a controller's worker list, where the gateway is
    /// under a controller: readiness waits for its first snapshot. It is
    /// held weakly. The dedicated listener keeps this state until the
    /// process exits, and the follower's task ends with its context.
    follower: Option<Weak<ListFollower>>,
    /// The policy registry of the gateway's own server, which the pairing
    /// mode in force and the wait for a count are read off. It is held
    /// weakly, as the follower is.
    policies: Option<Weak<PolicyRegistry>>,
}

impl std::fmt::Debug for ProbeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProbeState")
            .field("readiness", &self.readiness.load())
            .field("draining", &self.inflight_tracker.is_draining())
            .finish_non_exhaustive()
    }
}

impl ProbeState {
    /// Create probe state with an all-not-ready snapshot (matches the
    /// previous behaviour for an empty registry). The first recompute by
    /// the maintainer replaces it.
    pub fn new(inflight_tracker: Arc<InFlightRequestTracker>) -> Arc<Self> {
        Self::following(inflight_tracker, None, None)
    }

    /// [`Self::new`] over the follower of a controller's worker list, where
    /// the gateway is under a controller (`--grand-central-address`):
    /// readiness then waits for the follower's first snapshot
    /// ([`Self::readiness_response`]). And over the policy registry the
    /// gateway's routes read, for the pairing mode in force
    /// and the wait for a count. With neither it is [`Self::new`].
    pub(crate) fn following(
        inflight_tracker: Arc<InFlightRequestTracker>,
        follower: Option<&Arc<ListFollower>>,
        policies: Option<&Arc<PolicyRegistry>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            readiness: ArcSwap::from_pointee(ReadinessSnapshot::default()),
            inflight_tracker,
            follower: follower.map(Arc::downgrade),
            policies: policies.map(Arc::downgrade),
        })
    }

    fn awaits_hosts(&self) -> bool {
        let policies = self.policies.as_ref().and_then(Weak::upgrade);
        let engine = policies.and_then(|policies| policies.engine());
        engine.is_some_and(|engine| engine.awaits_hosts())
    }

    /// The pairing mode in force, which a prepared-input pipeline is judged
    /// under: the policy registry's word, where a pair's route reads it at
    /// each request. A state that holds no registry, or whose registry went
    /// with its context, reads the word the configuration puts in force at
    /// a start. With no policy spec both are the gateway's own setting.
    fn pairing_in_force(&self, router_config: &RouterConfig) -> PdPairingMode {
        match self.policies.as_ref().and_then(Weak::upgrade) {
            Some(policies) => policies.pd_pairing_mode(),
            None => router_config.pd_pairing_in_force(),
        }
    }

    /// Whether `model`'s active prefill placement weighs load against cache
    /// affinity, matching the prefill overload lift in Classic (`placement.rs`)
    /// and Grand Central (`InProcess::lifts_prefills`).
    fn prefill_weighs_load(&self, model: &str, router_config: &RouterConfig) -> bool {
        if let Some(weighs) = self
            .policies
            .as_ref()
            .and_then(Weak::upgrade)
            .and_then(|policies| policies.prefill_weighs_load(model))
        {
            return weighs;
        }
        matches!(
            router_config.mode.get_prefill_policy(&router_config.policy),
            PolicyConfig::CacheAware { .. }
        )
    }

    /// Whether a gateway under a controller still waits for the first
    /// snapshot of the controller's worker list. Never under no controller.
    /// A follower that is gone went with its context: the gateway is
    /// stopping, and it waits on.
    fn waits_for_the_controllers_list(&self) -> bool {
        self.follower.as_ref().is_some_and(|follower| {
            !follower
                .upgrade()
                .is_some_and(|follower| follower.has_first_snapshot())
        })
    }

    /// Current readiness snapshot (single atomic pointer load).
    pub fn readiness(&self) -> Arc<ReadinessSnapshot> {
        self.readiness.load_full()
    }

    fn engine_decides(&self, router_config: &RouterConfig) -> bool {
        self.policies.as_ref().and_then(Weak::upgrade).map_or_else(
            || router_config.engine_decides(),
            |policies| policies.engine().is_some(),
        )
    }

    fn epd_placement_for(
        &self,
        model: &str,
        router_config: &RouterConfig,
        pairing: PdPairingMode,
        overload_shed: bool,
        engine_decides: bool,
        mm_processing: MmProcessingMode,
    ) -> EpdPlacementPolicy {
        EpdPlacementPolicy {
            pairing,
            overload_shed,
            prefill_weighs_load: self.prefill_weighs_load(model, router_config),
            engine_decides,
            mm_processing,
        }
    }
    /// Re-derive the readiness snapshot from live state.
    ///
    /// This is the exact computation the `/readiness` handler used to run
    /// inline per probe (see `server::readiness` before #1694), relocated
    /// onto the maintainer task so probes become O(1) reads.
    pub fn recompute(
        &self,
        worker_registry: &WorkerRegistry,
        tokenizer_registry: &TokenizerRegistry,
        router_config: &RouterConfig,
    ) {
        self.recompute_with(
            worker_registry,
            router_config,
            |model_id| tokenizer_registry.get(model_id).is_some(),
            mm_settings().processing.value,
        );
    }

    /// Core of [`Self::recompute`] with the tokenizer lookup and the media
    /// placement injected, so tests can exercise the gating logic without
    /// loading real tokenizers or seeding the process-wide settings.
    ///
    /// Pipelines and pairs are judged under the four words in force, read here
    /// where placement reads them: the pairing mode ([`Self::pairing_in_force`]),
    /// the shed word of `worker_registry`, each model's prefill load weighting
    /// ([`Self::prefill_weighs_load`]), and whether Grand Central places
    /// requests.
    ///
    /// The workers come from the registry's immutable membership snapshot
    /// (the one the routing paths and the liveness sweep read): one pointer
    /// load while the fleet is stable, so the one-second checkpoint does not
    /// walk the worker map, lock its shards and clone every worker out of it
    /// when nothing has changed. Health and status are read live from each
    /// worker, as before.
    fn recompute_with(
        &self,
        worker_registry: &WorkerRegistry,
        router_config: &RouterConfig,
        tokenizer_registered: impl Fn(&str) -> bool,
        mm_processing: MmProcessingMode,
    ) {
        let workers = worker_registry.get_routing_workers();
        let healthy_workers: Vec<_> = workers.iter().filter(|w| w.is_healthy()).collect();

        let role_snapshot = |worker_type: WorkerType, threshold: ReadinessRoleConfig| {
            let registered_workers = workers
                .iter()
                .filter(|worker| *worker.worker_type() == worker_type)
                .count();
            let healthy_count = healthy_workers
                .iter()
                .filter(|worker| *worker.worker_type() == worker_type)
                .count();
            let required_workers = threshold.required_workers();
            ReadinessRoleSnapshot {
                healthy_workers: healthy_count,
                registered_workers,
                expected_workers: threshold.expected_workers,
                min_healthy_workers: threshold.min_healthy_workers,
                min_healthy_percent: threshold.min_healthy_percent,
                required_workers,
                ready: healthy_count >= required_workers,
            }
        };

        // PD/EPD capacity gates take precedence over the IGW shortcut. Service
        // discovery automatically enables IGW, so checking IGW first would
        // silently reduce configured role thresholds back to "any healthy
        // worker" in the deployment mode that needs them most.
        let (workers_ready, roles) = match &router_config.mode {
            RoutingMode::PrefillDecode { .. } => {
                let thresholds = router_config.pd_readiness.unwrap_or_default();
                let prefill = role_snapshot(WorkerType::Prefill, thresholds.prefill);
                let decode = role_snapshot(WorkerType::Decode, thresholds.decode);
                (
                    prefill.ready && decode.ready,
                    Some(ReadinessRolesSnapshot {
                        encode: None,
                        prefill,
                        decode,
                    }),
                )
            }
            RoutingMode::EncodePrefillDecode { .. } => {
                let thresholds = router_config.pd_readiness.unwrap_or_default();
                let encode = role_snapshot(WorkerType::Encode, Default::default());
                let prefill = role_snapshot(WorkerType::Prefill, thresholds.prefill);
                let decode = role_snapshot(WorkerType::Decode, thresholds.decode);
                // Keep encode telemetry in `roles.encode`, but gate gateway
                // readiness on prefill and decode so plain-text traffic keeps
                // flowing in degraded `text_only` mode when no encode worker
                // is healthy or registered.
                (
                    prefill.ready && decode.ready,
                    Some(ReadinessRolesSnapshot {
                        encode: Some(encode),
                        prefill,
                        decode,
                    }),
                )
            }
            RoutingMode::Regular { .. }
            | RoutingMode::OpenAI { .. }
            | RoutingMode::Anthropic { .. }
            | RoutingMode::Gemini { .. } => (!healthy_workers.is_empty(), None),
        };

        // A worker reports healthy (engine SERVING) as soon as its process is
        // up, but the gateway autoloads each gRPC-pipeline worker's tokenizer
        // asynchronously afterward (`SubmitTokenizerJobStep`,
        // fire-and-forget). Until that lands, generation requests are answered
        // 503 `tokenizer_not_ready` (503 `tokenizer_load_failed` once a load
        // was skipped or failed for good, or the tokenizer was removed), so
        // `/readiness` must not report ready yet.
        // Hold readiness until every healthy gRPC and ZMQ worker's tokenizer
        // is registered — both ride the gRPC pipeline and speak tokens on the
        // wire. HTTP/proxy workers never autoload a local tokenizer and are
        // exempt; when autoload is disabled the gateway does not manage
        // tokenizers at all.
        let mut tokenizers_ready = router_config.disable_tokenizer_autoload
            || healthy_workers
                .iter()
                .filter(|w| w.connection_mode().uses_grpc_pipeline())
                .all(|w| tokenizer_registered(w.model_id()));

        // Under worker-side media placement, a model whose workers report a
        // vision encoder and none of which processes media references refuses
        // every request that forwards media references
        // (`no_media_ref_capable_worker`): the ready body names it, and the
        // change is said once, here, not per probe.
        // Readiness itself is not held on it: the router still serves the
        // model's text requests and every other model, and a failed probe
        // would take the whole pod out of rotation for all of them.
        let media_unserved = models_without_media_processing(mm_processing, &workers);
        {
            let previous = self.readiness.load();
            if media_unserved != previous.models_without_media_processing {
                if media_unserved.is_empty() {
                    info!(
                        models = ?previous.models_without_media_processing,
                        "every multimodal model has a worker that processes media references \
                         again; /readiness no longer names any"
                    );
                } else {
                    warn!(
                        models = ?media_unserved,
                        "no worker processes media references for a model whose workers report \
                         a vision encoder: under --mm-processing worker its requests that \
                         forward media references are refused (no_media_ref_capable_worker) and \
                         /readiness names the model under models_without_media_processing until \
                         such a worker registers"
                    );
                }
            }
        }

        // The per-model section, from the registry's model index (a worker
        // that serves several models counts for each); the gateway's own
        // wildcard id is not a model entry, but an EPD wildcard worker still
        // participates in aggregate pipeline/pair readiness, and a model whose
        // last worker left between the two reads has no entry (the removal's
        // own recompute follows).
        let mut model_ids = worker_registry.get_models();
        model_ids.sort_unstable();
        let gc_engine = self
            .policies
            .as_ref()
            .and_then(Weak::upgrade)
            .and_then(|policies| policies.engine());
        let pairing = self.pairing_in_force(router_config);
        let overload_shed = worker_registry.overload_shed_enabled();
        let engine_decides = gc_engine.is_some() || self.engine_decides(router_config);
        let is_epd = matches!(router_config.mode, RoutingMode::EncodePrefillDecode { .. });
        let sglang_epd = router_config.is_sglang_epd();
        let mut epd_full_ready = false;
        let mut epd_text_only_ready = false;
        let models: Vec<_> = model_ids
            .into_iter()
            .filter_map(|model| {
                let of_model = worker_registry.get_by_model(&model);
                if of_model.is_empty() {
                    return None;
                }
                let is_wildcard = model == UNKNOWN_MODEL_ID;
                let placement = self.epd_placement_for(
                    &model,
                    router_config,
                    pairing,
                    overload_shed,
                    engine_decides,
                    mm_processing,
                );
                let entry = (!is_wildcard).then(|| {
                    ModelReadiness::derive(
                        model,
                        &of_model,
                        router_config,
                        placement,
                        gc_engine,
                        &tokenizer_registered,
                    )
                });
                if entry
                    .as_ref()
                    .is_some_and(|e| e.reason == Some("tokenizer_not_ready"))
                {
                    tokenizers_ready = false;
                }
                if is_epd {
                    let entry_ready = entry
                        .as_ref()
                        .map(|e| e.ready || e.reason == Some("tokenizer_not_ready"));
                    let model_id = entry
                        .as_ref()
                        .map_or(UNKNOWN_MODEL_ID, |e| e.model.as_str());
                    accumulate_epd_model_readiness(
                        sglang_epd,
                        &of_model,
                        EpdPolicyContext {
                            model: model_id,
                            placement,
                            engine: gc_engine,
                        },
                        entry_ready,
                        &mut epd_full_ready,
                        &mut epd_text_only_ready,
                    );
                }
                entry
            })
            .collect();

        let workers_ready = workers_ready && (!is_epd || epd_full_ready || epd_text_only_ready);
        let gateway_ready = workers_ready && tokenizers_ready;
        let encode_role = roles.and_then(|r| r.encode);
        let degraded_mode = if gateway_ready && is_epd && !epd_full_ready {
            Some(DEGRADED_MODE_TEXT_ONLY)
        } else {
            None
        };
        {
            let previous = self.readiness.load();
            match (previous.degraded_mode, degraded_mode) {
                (None, Some(mode)) => {
                    warn!(
                        degraded_mode = mode,
                        healthy_encode = encode_role.map_or(0, |e| e.healthy_workers),
                        registered_encode = encode_role.map_or(0, |e| e.registered_workers),
                        "EPD readiness entered degraded mode ({mode}): no healthy compatible \
                         encode pipeline; plain-text requests remain served while multimodal \
                         requests return 503"
                    );
                }
                (Some(prev_mode), None) if gateway_ready => {
                    info!(
                        previous_degraded_mode = prev_mode,
                        healthy_encode = encode_role.map_or(0, |e| e.healthy_workers),
                        "EPD readiness recovered from degraded mode ({prev_mode}): healthy \
                         compatible encode pipeline is available"
                    );
                }
                (Some(prev_mode), None) => {
                    warn!(
                        previous_degraded_mode = prev_mode,
                        workers_ready,
                        tokenizers_ready,
                        healthy_prefill = roles.map_or(0, |r| r.prefill.healthy_workers),
                        healthy_decode = roles.map_or(0, |r| r.decode.healthy_workers),
                        "EPD readiness lost degraded mode ({prev_mode}): gateway is no longer ready"
                    );
                }
                (Some(prev_mode), Some(mode)) if prev_mode != mode => {
                    warn!(
                        previous_degraded_mode = prev_mode,
                        degraded_mode = mode,
                        "EPD readiness degraded mode changed from {prev_mode} to {mode}"
                    );
                }
                _ => {}
            }
        }
        self.readiness.store(Arc::new(ReadinessSnapshot {
            workers_ready,
            tokenizers_ready,
            degraded_mode,
            healthy_workers: healthy_workers.len(),
            total_workers: workers.len(),
            roles,
            models_without_media_processing: media_unserved,
            models,
        }));
    }

    /// Build the `/readiness` response from cached state only: one drain
    /// flag load plus one snapshot pointer load — no registry access.
    ///
    /// While draining, readiness reports not-ready with reason `"draining"`
    /// so load balancers stop routing new connections during shutdown
    /// (liveness intentionally stays OK). Under worker-side media placement,
    /// the ready body names models no worker processes media for under
    /// `models_without_media_processing`; status stays ready because the pod
    /// serves everything else. In EPD mode without a healthy compatible encode
    /// pipeline, the ready body adds `"degraded": true` and
    /// `"degraded_mode": "text_only"` while status stays ready for plain-text
    /// traffic. PD/EPD responses additionally expose the cached per-role
    /// capacity decision. Both bodies carry the per-model section (`models`).
    ///
    /// A gateway under a controller reports not-ready, behind the drain's
    /// answer, until its follower has taken a first snapshot of the
    /// controller's worker list (`NO_LIST_FROM_THE_CONTROLLER`): one more
    /// flag read, and none under no controller; so does a wait for a count
    /// of gateways (`NO_COUNT_OF_GATEWAYS`). The follower lays a snapshot's
    /// workers into the registry one after another, so the cached state can
    /// read ready over a part of the first list. The follower's word comes
    /// behind the whole of it.
    pub fn readiness_response(&self) -> Response {
        if self.inflight_tracker.is_draining() {
            return mark_probe(
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({
                        "status": "not ready",
                        "reason": "draining"
                    })),
                )
                    .into_response(),
            );
        }
        let waits = if self.waits_for_the_controllers_list() {
            Some(NO_LIST_FROM_THE_CONTROLLER)
        } else {
            self.awaits_hosts().then_some(NO_COUNT_OF_GATEWAYS)
        };
        if let Some(reason) = waits {
            return mark_probe(
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({
                        "status": "not ready",
                        "reason": reason
                    })),
                )
                    .into_response(),
            );
        }

        let snapshot = self.readiness.load();
        if snapshot.workers_ready && snapshot.tokenizers_ready {
            let mut body = json!({
                "status": "ready",
                "healthy_workers": snapshot.healthy_workers,
                "total_workers": snapshot.total_workers
            });
            if let Some(degraded_mode) = snapshot.degraded_mode {
                body["degraded"] = json!(true);
                body["degraded_mode"] = json!(degraded_mode);
            }
            if let Some(roles) = snapshot.roles {
                body["roles"] = json!(roles);
            }
            if !snapshot.models_without_media_processing.is_empty() {
                body["models_without_media_processing"] =
                    json!(snapshot.models_without_media_processing);
            }
            body["models"] = json!(snapshot.models);
            mark_probe((StatusCode::OK, Json(body)).into_response())
        } else {
            let reason = if snapshot.workers_ready {
                "tokenizer not yet registered"
            } else {
                "insufficient healthy workers"
            };
            let mut body = json!({"status": "not ready", "reason": reason});
            if let Some(roles) = snapshot.roles {
                body["roles"] = json!(roles);
            }
            body["models"] = json!(snapshot.models);
            mark_probe((StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response())
        }
    }
}

/// Body served by `/liveness` and `/health` on both listeners. Liveness
/// deliberately stays OK while draining: the process is healthy, it is
/// just not accepting new work.
pub fn liveness_response() -> Response {
    mark_probe((StatusCode::OK, "OK").into_response())
}

/// Attach the [`ProbeResponse`] logging marker: probe statuses (503 "not
/// ready" included) are expected states polled on a tight interval, and the
/// HTTP logging layer demotes marked responses to DEBUG.
fn mark_probe(mut response: Response) -> Response {
    response.extensions_mut().insert(ProbeResponse);
    response
}

/// Spawn the readiness maintainer: recomputes the snapshot on every
/// `WorkerRegistry` event (bursts coalesced into one recompute) and on a
/// checkpoint interval that catches what no event carries, which the doc of
/// `CHECKPOINT_INTERVAL` lists (a lagged broadcast recomputes in the event
/// arm itself). The loop runs on the caller's runtime — if that runtime is
/// starved the snapshot goes stale but probes still answer in O(1), which
/// is the failure mode we want (stale-but-served, never timed out).
///
/// The initial snapshot is computed synchronously, after subscribing (so no
/// event can fall between snapshot and subscription): workers registered
/// before this call are reflected the moment it returns.
///
/// The task holds the worker and tokenizer registries by [`Weak`] and
/// `upgrade()`s them each iteration, stopping the moment the owning server
/// drops them. Holding strong `Arc`s would form a reference cycle — the
/// registry owns the event `Sender`, so a task that also owned a registry
/// `Arc` would keep that `Sender` (and thus the whole registry graph and
/// `ProbeState`) alive for the entire process, never observing
/// `RecvError::Closed` and never exiting. That leak is invisible for a
/// single long-lived process but matters for tests and embedded callers that
/// create and drop servers. This task takes the Weak route since readiness
/// gates traffic and the fix is self-contained. `probe_state` stays a strong
/// `Arc` because the dedicated listener thread shares it and outlives the
/// maintainer.
pub fn spawn_readiness_maintainer(
    probe_state: Arc<ProbeState>,
    worker_registry: Arc<WorkerRegistry>,
    tokenizer_registry: Arc<TokenizerRegistry>,
    router_config: RouterConfig,
) -> JoinHandle<()> {
    // Subscribe before downgrading: the broadcast `Receiver` is independent
    // of the registry `Arc`, so it keeps delivering events (and reports
    // `Closed` once every `Sender` is gone) even though the task no longer
    // holds the registry strongly.
    let mut rx = worker_registry.subscribe_events();
    // Initial synchronous recompute while the strong Arcs are still in scope,
    // so workers registered before this call are reflected on return.
    probe_state.recompute(&worker_registry, &tokenizer_registry, &router_config);

    let worker_registry = Arc::downgrade(&worker_registry);
    let tokenizer_registry = Arc::downgrade(&tokenizer_registry);

    #[expect(
        clippy::disallowed_methods,
        reason = "readiness maintainer runs for the lifetime of the server (and exits when the registry is dropped)"
    )]
    tokio::spawn(async move {
        let mut checkpoint = tokio::time::interval(CHECKPOINT_INTERVAL);
        // Recompute is idempotent, so a starved maintainer only needs one
        // catch-up tick, not the default `Burst` of backlogged ticks.
        checkpoint.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        checkpoint.tick().await; // skip first immediate tick

        loop {
            tokio::select! {
                event = rx.recv() => {
                    match event {
                        Ok(_) => drain_pending(&mut rx),
                        Err(RecvError::Lagged(n)) => {
                            warn!("readiness maintainer lagged by {n} worker events, recomputing");
                        }
                        Err(RecvError::Closed) => {
                            debug!("worker broadcast closed, readiness maintainer stopping");
                            break;
                        }
                    }
                }
                _ = checkpoint.tick() => {
                    // Catch what no event carries: tokenizer registrations
                    // and removals, and the pairing, shed, and prefill
                    // load-weighting words in force.
                }
            }

            // Stop once the owning server drops the registries: upgrading
            // fails, breaking the would-be reference cycle so the task and
            // the registries deallocate on teardown.
            let (Some(workers), Some(tokenizers)) =
                (worker_registry.upgrade(), tokenizer_registry.upgrade())
            else {
                debug!("worker registry dropped, readiness maintainer stopping");
                break;
            };
            probe_state.recompute(&workers, &tokenizers, &router_config);
        }
    })
}

/// Drain every event already queued behind the one just received so a burst
/// collapses into a single recompute. The recompute reads live registry
/// state, so dropped/lagged event payloads are irrelevant.
fn drain_pending(rx: &mut Receiver<WorkerEvent>) {
    loop {
        match rx.try_recv() {
            Ok(_) => {}
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            Err(TryRecvError::Lagged(n)) => {
                warn!("readiness maintainer lagged by {n} worker events while draining");
            }
        }
    }
}

// ── Dedicated probe listener ────────────────────────────────────────────

async fn probe_liveness() -> Response {
    liveness_response()
}

async fn probe_readiness(State(state): State<Arc<ProbeState>>) -> Response {
    state.readiness_response()
}

/// Minimal router for the dedicated probe listener: the three trivial probe
/// routes only (`health_generate` stays on the main listener — it proxies
/// to workers and is not an orchestrator probe), no middleware, no fallback
/// surprises beyond axum's default 404.
pub fn probe_router(probe_state: Arc<ProbeState>) -> Router {
    Router::new()
        .route("/liveness", get(probe_liveness))
        .route("/readiness", get(probe_readiness))
        .route("/health", get(probe_liveness))
        .with_state(probe_state)
}

/// Handle to a running dedicated probe listener and its OS thread, allowing
/// startup error paths to shut the listener down and wait for its socket to
/// close before returning.
///
/// Dropping this handle does NOT shut down the listener (so
/// [`start_probe_listener`] keeps running for process lifetime, and
/// `ObservabilityGuard::disarm` leaves probes alive across shutdown drain).
pub(crate) struct ProbeListenerHandle {
    handle: axum_server::Handle<SocketAddr>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl ProbeListenerHandle {
    /// Non-blocking shutdown signal used by `ObservabilityGuard::drop` as a
    /// best-effort fallback when the future is dropped without awaiting
    /// [`Self::shutdown`].
    pub(crate) fn request_shutdown(&self) {
        self.handle.shutdown();
    }

    /// Request shutdown and wait for the dedicated probe thread to exit so the
    /// bound socket is closed and immediately rebindable before returning.
    pub(crate) async fn shutdown(&mut self) {
        self.handle.shutdown();
        if let Some(thread) = self.thread.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = thread.join();
            })
            .await;
        }
    }
}

/// Start the dedicated probe listener on `host:port`.
///
/// Binds synchronously so startup fails fast on port conflicts, then serves
/// the [`probe_router`] from a current-thread tokio runtime that drives the
/// event loop directly on its own OS thread (the `build_in_runtime`
/// pattern): probes keep answering even when every request-runtime worker is
/// busy, and the O(1) handlers never need extra worker threads. The thread
/// and runtime live until process exit — probes must stay answerable through
/// the whole drain window. `timeouts` bound a connection that carries no
/// request, as on the data listener. Returns the bound address (useful when
/// `port` is `0`).
pub fn start_probe_listener(
    host: &str,
    port: u16,
    probe_state: Arc<ProbeState>,
    timeouts: ConnectionTimeouts,
) -> Result<SocketAddr, String> {
    start_probe_listener_with_handle(host, port, probe_state, timeouts).map(|(addr, _)| addr)
}

/// Like [`start_probe_listener`], also returning a [`ProbeListenerHandle`] so
/// `server::startup_with` can shut down and join the probe listener thread if
/// a later startup step fails before serving begins.
pub(crate) fn start_probe_listener_with_handle(
    host: &str,
    port: u16,
    probe_state: Arc<ProbeState>,
    timeouts: ConnectionTimeouts,
) -> Result<(SocketAddr, ProbeListenerHandle), String> {
    // Parse host+port exactly like the main listener (server.rs), through the
    // shared bind-host rule: IPv6 with or without brackets (`::`, `[::]`,
    // `::1`), and a bad host is a hard error rather than a silent rebind to
    // 0.0.0.0 (which would hide a config typo and widen exposure). `port` may
    // be 0 here on purpose — the ephemeral-port tests bind through this path;
    // the config-sourced value is rejected for 0 at the validation layer.
    let addr = bind_socket_addr(host, port).map_err(|err| format!("probe listener: {err}"))?;

    let listener = std::net::TcpListener::bind(addr)
        .map_err(|err| format!("failed to bind probe listener on {addr}: {err}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|err| format!("failed to set probe listener non-blocking: {err}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|err| format!("failed to read probe listener address: {err}"))?;
    let handle = axum_server::Handle::new();
    let server_handle = handle.clone();

    let thread = std::thread::Builder::new()
        .name("smg-probe".to_string())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(err) => {
                    error!("Failed to build probe listener runtime: {err}");
                    return;
                }
            };
            runtime.block_on(async move {
                let server = match axum_server::from_tcp(listener) {
                    Ok(server) => server
                        .acceptor(http_acceptor(timeouts))
                        .handle(server_handle),
                    Err(err) => {
                        error!("Failed to adopt probe listener socket: {err}");
                        return;
                    }
                };
                info!(
                    "Probe listener serving /liveness, /readiness, /health on {local_addr} \
                     (dedicated current-thread runtime)"
                );
                if let Err(err) = server
                    .serve(probe_router(probe_state).into_make_service())
                    .await
                {
                    error!("Probe listener error: {err}");
                }
            });
        })
        .map_err(|err| format!("failed to spawn probe listener thread: {err}"))?;

    Ok((
        local_addr,
        ProbeListenerHandle {
            handle,
            thread: Some(thread),
        },
    ))
}

/// Active placement words that govern EPD pair and pipeline admission in
/// readiness probes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EpdPlacementPolicy {
    pub pairing: PdPairingMode,
    pub overload_shed: bool,
    pub prefill_weighs_load: bool,
    pub engine_decides: bool,
    pub mm_processing: MmProcessingMode,
}

/// Per-model readiness context bundling placement flags with the active
/// Grand Central engine (when attached) so binding label selectors and active
/// encode profile filters are evaluated directly against the live spec.
#[derive(Clone, Copy)]
struct EpdPolicyContext<'a> {
    model: &'a str,
    placement: EpdPlacementPolicy,
    engine: Option<&'static InProcess>,
}

impl EpdPolicyContext<'_> {
    fn binding_scoped_workers<'w>(
        self,
        workers: &'w [Arc<dyn Worker>],
    ) -> Cow<'w, [Arc<dyn Worker>]> {
        let Some(engine) = self.engine.filter(|_| self.placement.engine_decides) else {
            return Cow::Borrowed(workers);
        };
        if workers
            .iter()
            .all(|worker| engine.epd_binding_admits_worker(self.model, worker.as_ref()))
        {
            return Cow::Borrowed(workers);
        }
        Cow::Owned(
            workers
                .iter()
                .filter(|worker| engine.epd_binding_admits_worker(self.model, worker.as_ref()))
                .cloned()
                .collect(),
        )
    }

    fn encode_worker_open(self, worker: &dyn Worker, overload_lifted: bool) -> bool {
        if let Some(engine) = self.engine.filter(|_| self.placement.engine_decides) {
            return engine.epd_encode_worker_open(self.model, worker, overload_lifted);
        }
        worker_admitted(worker, overload_lifted)
    }

    fn effective_placement(self) -> EpdPlacementPolicy {
        let overload_shed = self
            .engine
            .filter(|_| self.placement.engine_decides)
            .and_then(|engine| engine.epd_steers_all_vetoed(self.model))
            .map_or(self.placement.overload_shed, |steers| !steers);
        EpdPlacementPolicy {
            overload_shed,
            ..self.placement
        }
    }
}

/// Filter `workers` belonging to `pool`.
fn collect_pool_workers(workers: &[Arc<dyn Worker>], pool: RoutingPool) -> Vec<&dyn Worker> {
    workers
        .iter()
        .map(Arc::as_ref)
        .filter(|w| pool.matches(*w))
        .collect()
}

/// Update `(epd_full_ready, epd_text_only_ready)` from one model's worker pool
/// under `ctx`.
///
/// A model waiting solely on tokenizer autoload already has a compatible
/// worker pipeline; only models with an encode worker count toward full EPD
/// readiness.
fn accumulate_epd_model_readiness(
    sglang_epd: bool,
    workers: &[Arc<dyn Worker>],
    ctx: EpdPolicyContext<'_>,
    entry_ready_for_workers: Option<bool>,
    epd_full_ready: &mut bool,
    epd_text_only_ready: &mut bool,
) {
    let has_encode = workers
        .iter()
        .any(|worker| *worker.worker_type() == WorkerType::Encode);
    let ready_for_workers = entry_ready_for_workers
        .unwrap_or_else(|| epd_pipeline_or_text_ready(sglang_epd, has_encode, workers, ctx));
    if ready_for_workers {
        if has_encode {
            *epd_full_ready = true;
        }
        *epd_text_only_ready = true;
    } else if has_encode && !*epd_text_only_ready && epd_text_pair_ready(sglang_epd, workers, ctx) {
        *epd_text_only_ready = true;
    }
}

/// Whether `worker` is admitted under `lift`: either currently eligible or,
/// when `lift` is true, vetoed by overload alone.
fn worker_admitted(worker: &dyn Worker, lift: bool) -> bool {
    let state = worker.routing_state();
    state.eligible() || (lift && state.overloaded && state.eligible_ignoring_overload())
}

/// Whether `prefill` has any statically compatible decode partner in `decodes`
/// on `wire` under `pairing`.
fn has_wire_partner(
    prefill: &dyn Worker,
    decodes: &[&dyn Worker],
    wire: PdWire,
    pairing: PdPairingMode,
) -> bool {
    decodes.iter().any(|d| {
        wire.mismatch(prefill.pd_pairing(), d.pd_pairing(), pairing)
            .is_none()
    })
}

/// Compute pool-level overload lift flags `(lift_prefill, lift_decode)` for
/// `prefills` and `decodes`, matching pair placement in `placement.rs` and
/// `grand_central`:
///
/// - Under `overload_shed`, overload is never lifted on either side.
/// - Otherwise, if every statically pairable prefill (`pairs.prefill`, per
///   `is_paired_prefill`) or every decode in `decodes` is unavailable, the
///   all-vetoed pool fallback lifts overload on both sides; otherwise overload
///   is lifted on prefills only when the active prefill policy weighs load
///   against affinity.
fn pd_overload_lifts(
    prefills: &[&dyn Worker],
    decodes: &[&dyn Worker],
    placement: EpdPlacementPolicy,
    is_paired_prefill: impl Fn(&dyn Worker) -> bool,
) -> (bool, bool) {
    if placement.overload_shed {
        return (false, false);
    }
    let prefill_all_vetoed = !prefills
        .iter()
        .any(|p| p.is_available() && is_paired_prefill(*p));
    let decode_all_vetoed = !decodes.iter().any(|d| d.is_available());
    let any_side_all_vetoed = prefill_all_vetoed || decode_all_vetoed;
    (
        any_side_all_vetoed || placement.prefill_weighs_load,
        any_side_all_vetoed,
    )
}

/// Whether `worker` is routable under `placement::relaxed_pair`'s liveness
/// fallback tier: healthy, circuit breaker closed (matching
/// `overload::routable_but_for_veto`, which allows liveness-stalled workers),
/// and not overloaded when `overload_shed` is enabled.
fn worker_routable_for_liveness_fallback(worker: &dyn Worker, overload_shed: bool) -> bool {
    let state = worker.routing_state();
    state.healthy && state.can_execute && !(overload_shed && state.overloaded)
}

/// Whether `prefills` and `decodes` under `is_paired_prefill` trigger
/// `placement::relaxed_pair`'s all-vetoed liveness fallback: at least one
/// side (statically pairable prefills or all decodes) has no available worker
/// and is not both all-overloaded and shedding.
fn liveness_fallback_applies(
    prefills: &[&dyn Worker],
    decodes: &[&dyn Worker],
    placement: EpdPlacementPolicy,
    is_paired_prefill: impl Fn(&dyn Worker) -> bool,
) -> bool {
    let pool_all_vetoed_for_liveness = |pool: &[&dyn Worker]| -> bool {
        let mut routable = pool
            .iter()
            .copied()
            .filter(|w| {
                let s = w.routing_state();
                s.healthy && s.can_execute
            })
            .peekable();
        if routable.peek().is_none() {
            return false;
        }
        let mut any_available = false;
        let mut all_overloaded = true;
        for w in routable {
            let state = w.routing_state();
            if state.eligible() {
                any_available = true;
            }
            if !state.overloaded {
                all_overloaded = false;
            }
        }
        !any_available && !(placement.overload_shed && all_overloaded)
    };
    let paired_prefills: Vec<&dyn Worker> = prefills
        .iter()
        .copied()
        .filter(|p| is_paired_prefill(*p))
        .collect();
    pool_all_vetoed_for_liveness(&paired_prefills) || pool_all_vetoed_for_liveness(decodes)
}

/// Effective media-reference demand for unhinted EPD multimodal requests,
/// matching `multimodal::resolve_mm_processing_for` over the full registered
/// model pool.
fn non_sglang_effective_media_refs(
    mm_processing: MmProcessingMode,
    workers: &[Arc<dyn Worker>],
) -> bool {
    match mm_processing {
        MmProcessingMode::Router => false,
        MmProcessingMode::Worker => true,
        MmProcessingMode::Auto => {
            let mut encoders = workers
                .iter()
                .filter(|worker| *worker.worker_type() == WorkerType::Encode)
                .peekable();
            encoders.peek().is_some()
                && encoders.all(|worker| {
                    encoder_takes_ref_handoff(worker.as_ref())
                        && labels::accepts_media_refs(worker.as_ref())
                })
        }
    }
}

/// Whether `workers` hold an admitted compatible pipeline (when `has_encode`)
/// or plain-text prefill/decode pair for the configured EPD mode.
fn epd_pipeline_or_text_ready(
    sglang_epd: bool,
    has_encode: bool,
    workers: &[Arc<dyn Worker>],
    ctx: EpdPolicyContext<'_>,
) -> bool {
    match (sglang_epd, has_encode) {
        (true, true) => prepared_pipeline_ready_for_policy(workers, ctx),
        (true, false) => sglang_epd_text_pair_ready(workers, ctx),
        (false, true) => non_sglang_epd_pipeline_ready(workers, ctx),
        (false, false) => non_sglang_epd_text_pair_ready(workers, ctx),
    }
}

/// Whether `workers` hold an admitted compatible plain-text prefill/decode pair
/// for the configured EPD mode.
fn epd_text_pair_ready(
    sglang_epd: bool,
    workers: &[Arc<dyn Worker>],
    ctx: EpdPolicyContext<'_>,
) -> bool {
    if sglang_epd {
        sglang_epd_text_pair_ready(workers, ctx)
    } else {
        non_sglang_epd_text_pair_ready(workers, ctx)
    }
}

/// Whether an `Encode` worker carries a prepared-input runtime, a valid
/// prepared-input contract (`EncodeHandoff::PreparedInput`, `version`,
/// `layout_contract`, `topology_contract`, and `role == "encoder"`), and the
/// multimodal placement capabilities (`accepts_media_refs` and vision support)
/// required by Grand Central and Classic selection.
fn prepared_encoder_capable(encoder: &dyn Worker) -> bool {
    encode::encode_handoff(encoder.metadata().spec.runtime_type)
        == Some(EncodeHandoff::PreparedInput)
        && encoder
            .prepared_input()
            .is_some_and(|cap| encode::prepared_contract(cap, WorkerType::Encode).is_some())
        && labels::accepts_media_refs(encoder)
        && !labels::worker_language_model_only(encoder)
}

/// Whether a non-SGLang `Encode` worker on `RoutingPool::GrpcEncode` can serve
/// multimodal requests under `encode_handoff` and `media_refs`.
fn grpc_encoder_capable(encoder: &dyn Worker, media_refs: bool) -> bool {
    !labels::worker_language_model_only(encoder)
        && (!media_refs || labels::accepts_media_refs(encoder))
        && match encode::encode_handoff(encoder.metadata().spec.runtime_type) {
            Some(EncodeHandoff::Push) => {
                encode::ec_role(&encoder.metadata().spec.labels, "ec_producer")
            }
            Some(EncodeHandoff::Rendezvous) => !media_refs,
            Some(EncodeHandoff::PreparedInput) | None => false,
        }
}

/// Whether a capable non-SGLang `encoder` can drive `(prefill, decode)`.
fn grpc_pair_fits(encoder: &dyn Worker, prefill: &dyn Worker, decode: &dyn Worker) -> bool {
    match encode::encode_handoff(encoder.metadata().spec.runtime_type) {
        Some(EncodeHandoff::Push | EncodeHandoff::Rendezvous) => {
            encoder_feeds(encoder, prefill) && encoder_feeds(encoder, decode)
        }
        Some(EncodeHandoff::PreparedInput) | None => false,
    }
}

/// Whether a non-SGLang EPD model with registered encode workers holds an
/// admitted E/P/D pipeline under `ctx`.
///
/// Computes the effective media-reference mode over all registered model
/// workers before applying Grand Central binding label restrictions, and
/// mirrors request placement (`grpc_encoder_capable`, `encoder_feeds`, EC
/// contracts, overload lifting, `engine_decides`, and liveness fallback).
/// For HTTP-only encode workers in non-gRPC setups, requires an admitted HTTP
/// encode worker alongside an admitted HTTP P/D pair.
fn non_sglang_epd_pipeline_ready(workers: &[Arc<dyn Worker>], ctx: EpdPolicyContext<'_>) -> bool {
    let media_refs = non_sglang_effective_media_refs(ctx.placement.mm_processing, workers);
    let grpc_ready = grpc_encode_pipeline_ready(
        workers,
        ctx,
        media_refs,
        |encoder| grpc_encoder_capable(encoder, media_refs),
        encoder_feeds,
        grpc_pair_fits,
    );
    if grpc_ready {
        return true;
    }
    let effective_placement = ctx.effective_placement();
    let scoped = ctx.binding_scoped_workers(workers);
    let http_encode_admitted = scoped.iter().any(|worker| {
        *worker.worker_type() == WorkerType::Encode
            && *worker.connection_mode() == ConnectionMode::Http
            && worker_admitted(worker.as_ref(), !effective_placement.overload_shed)
    });
    http_encode_admitted && wire_text_pair_ready(scoped.as_ref(), PdWire::Http, effective_placement)
}

/// Whether `workers` hold an admitted plain-text P/D pair on `wire` under
/// `placement` (with the same pool-level overload and liveness fallbacks as
/// pair placement).
fn wire_text_pair_ready(
    workers: &[Arc<dyn Worker>],
    wire: PdWire,
    placement: EpdPlacementPolicy,
) -> bool {
    let (prefill_pool, decode_pool) = wire.pools();
    let all_prefills = collect_pool_workers(workers, prefill_pool);
    let all_decodes = collect_pool_workers(workers, decode_pool);
    let wire_matches = |p: &dyn Worker, d: &dyn Worker| {
        wire.mismatch(p.pd_pairing(), d.pd_pairing(), placement.pairing)
            .is_none()
    };
    any_admitted_pd_pair(
        &all_prefills,
        &all_decodes,
        placement,
        matches!(wire, PdWire::Grpc),
        |p| has_wire_partner(p, &all_decodes, wire, placement.pairing),
        wire_matches,
        wire_matches,
    )
}

/// Whether `prefills` and `decodes` hold an admitted pair under `can_pair`.
///
/// Determines the winning placement tier across runtimes (`tier_can_pair`,
/// honoring `runtime_specific` preference for `Specified` runtimes) before
/// checking `can_pair`: if any `(prefill, decode)` pair satisfies
/// `tier_can_pair` in the non-liveness tier (`open` / `LiftedVeto::Overload`),
/// placement never enters `relaxed_pair`'s liveness fallback (`tier_can_pair`
/// matches in Tier 1 without `can_pair` returning `false`).
fn any_admitted_pd_pair(
    prefills: &[&dyn Worker],
    decodes: &[&dyn Worker],
    placement: EpdPlacementPolicy,
    runtime_specific: bool,
    is_paired_prefill: impl Fn(&dyn Worker) -> bool,
    tier_can_pair: impl Fn(&dyn Worker, &dyn Worker) -> bool,
    can_pair: impl Fn(&dyn Worker, &dyn Worker) -> bool,
) -> bool {
    let has_pair = |p_ok: &dyn Fn(&dyn Worker) -> bool,
                    d_ok: &dyn Fn(&dyn Worker) -> bool,
                    pair_ok: &dyn Fn(&dyn Worker, &dyn Worker) -> bool| {
        prefills.iter().copied().filter(|p| p_ok(*p)).any(|p| {
            decodes
                .iter()
                .copied()
                .filter(|d| d_ok(*d))
                .any(|d| pair_ok(p, d))
        })
    };
    let (lift_prefill, lift_decode) =
        pd_overload_lifts(prefills, decodes, placement, &is_paired_prefill);
    let tier1_p = |p: &dyn Worker| worker_admitted(p, lift_prefill);
    let tier1_d = |d: &dyn Worker| worker_admitted(d, lift_decode);
    let only_specified = runtime_specific
        && has_pair(
            &|p| tier1_p(p) && p.metadata().spec.runtime_type.is_specified(),
            &|d| tier1_d(d) && d.metadata().spec.runtime_type.is_specified(),
            &tier_can_pair,
        );
    let t1_p = |p: &dyn Worker| {
        tier1_p(p) && (!only_specified || p.metadata().spec.runtime_type.is_specified())
    };
    let t1_d = |d: &dyn Worker| {
        tier1_d(d) && (!only_specified || d.metadata().spec.runtime_type.is_specified())
    };
    if has_pair(&t1_p, &t1_d, &can_pair) {
        return true;
    }
    if has_pair(&t1_p, &t1_d, &tier_can_pair) {
        return false;
    }
    liveness_fallback_applies(prefills, decodes, placement, &is_paired_prefill)
        && has_pair(
            &|p| worker_routable_for_liveness_fallback(p, placement.overload_shed),
            &|d| worker_routable_for_liveness_fallback(d, placement.overload_shed),
            &can_pair,
        )
}

/// Whether `workers` hold an admitted, wire-compatible plain-text P/D pair for
/// a non-SGLang EPD model under `ctx` (checking both gRPC and HTTP wires).
fn non_sglang_epd_text_pair_ready(workers: &[Arc<dyn Worker>], ctx: EpdPolicyContext<'_>) -> bool {
    let placement = ctx.effective_placement();
    let scoped = ctx.binding_scoped_workers(workers);
    [PdWire::Grpc, PdWire::Http]
        .into_iter()
        .any(|wire| wire_text_pair_ready(scoped.as_ref(), wire, placement))
}

/// Whether `prefill` and `decode` are statically compatible for plain-text
/// SGLang EPD pairing under `mode`.
///
/// A bare pair requires neither worker to advertise `sglang_prepared` (so a
/// malformed `sglang_prepared` label that failed to parse cannot masquerade
/// as a bare worker); a prepared pair requires [`prepared_input::pd_pair_fits`].
/// Both cases must pass [`PdWire::mismatch`] on `PdWire::Grpc`, enforcing
/// matching known runtimes and `sglang_prepared_key` even under
/// `PdPairingMode::Off`.
fn sglang_epd_text_pair_compatible(
    prefill: &dyn Worker,
    decode: &dyn Worker,
    mode: PdPairingMode,
) -> bool {
    let cap_compatible = match (prefill.prepared_input(), decode.prepared_input()) {
        (None, None) => {
            !prefill
                .metadata()
                .spec
                .labels
                .contains_key(prepared_input::CAPABILITY_LABEL)
                && !decode
                    .metadata()
                    .spec
                    .labels
                    .contains_key(prepared_input::CAPABILITY_LABEL)
        }
        (Some(_), Some(_)) => prepared_input::pd_pair_fits(prefill, decode),
        _ => false,
    };
    cap_compatible
        && PdWire::Grpc
            .mismatch(prefill.pd_pairing(), decode.pd_pairing(), mode)
            .is_none()
}

/// Whether the admitted workers hold one prepared-input pipeline: an encoder, a prefill
/// and a decode under the contracts, the pairing rule and the overload fallback that
/// request placement applies.
#[cfg(test)]
pub(crate) fn prepared_pipeline_ready(
    workers: &[Arc<dyn Worker>],
    mode: PdPairingMode,
    overload_shed: bool,
) -> bool {
    prepared_pipeline_ready_for_policy(
        workers,
        EpdPolicyContext {
            model: "",
            placement: EpdPlacementPolicy {
                pairing: mode,
                overload_shed,
                prefill_weighs_load: false,
                engine_decides: false,
                mm_processing: MmProcessingMode::Auto,
            },
            engine: None,
        },
    )
}

/// Whether the admitted workers hold one prepared-input pipeline under `ctx`.
///
/// Mirrors multimodal EPD placement (`worker_selection.rs` and `grand_central`),
/// applying Grand Central binding label restrictions and evaluating P/D
/// overload and liveness fallbacks over the encoder-compatible subsets with
/// `prepared_input::pipeline_fits`.
fn prepared_pipeline_ready_for_policy(
    workers: &[Arc<dyn Worker>],
    ctx: EpdPolicyContext<'_>,
) -> bool {
    grpc_encode_pipeline_ready(
        workers,
        ctx,
        true,
        prepared_encoder_capable,
        prepared_input::compatible,
        prepared_input::pipeline_fits,
    )
}

/// Whether a `GrpcEncode` worker satisfies `encode_selection_over`'s `capable`
/// filter (`for_gc_class == false`) or `EncodeClasses`/`Wanted::takes`
/// membership (`for_gc_class == true`, independent of overload/open state).
fn grpc_encode_candidate_matches(
    encoder: &dyn Worker,
    media_refs: bool,
    for_gc_class: bool,
) -> bool {
    if labels::worker_language_model_only(encoder)
        || (media_refs && !labels::accepts_media_refs(encoder))
    {
        return false;
    }
    let spec = &encoder.metadata().spec;
    match encode::encode_handoff(spec.runtime_type) {
        Some(EncodeHandoff::PreparedInput) => encoder.prepared_input().is_some_and(|cap| {
            !for_gc_class || encode::prepared_contract(cap, WorkerType::Encode).is_some()
        }),
        Some(EncodeHandoff::Push) => encode::ec_role(&spec.labels, "ec_producer"),
        Some(EncodeHandoff::Rendezvous) => !media_refs,
        None => false,
    }
}

/// Whether `worker` carries vision support as `stated_facts` reports it to Grand
/// Central: runtime-specified non-`Push` decodes (`Sglang`, `TokenSpeed`) are
/// never held to decode vision labels, whereas `Push` decodes (`Vllm`) and
/// encoders honor `supports_vision=false`.
fn gc_stated_vision(worker: &dyn Worker) -> bool {
    let runtime = worker.metadata().spec.runtime_type;
    if *worker.worker_type() == WorkerType::Decode {
        runtime.is_specified()
            && (!runtime.decode_held_to_vision() || !labels::worker_language_model_only(worker))
    } else {
        !labels::worker_language_model_only(worker)
    }
}

/// Decode vision gate (`decode_vision` in `worker_selection.rs`) used by
/// `encode_selection_over`'s `prefer_vision` check and `eligible` filter.
fn selection_decode_vision(worker: &dyn Worker) -> bool {
    !worker.metadata().spec.runtime_type.decode_held_to_vision()
        || !labels::worker_language_model_only(worker)
}

/// Whether `encoder` hands encoded items to `prefill` under `EncodeClasses`
/// (`encode_classes.rs::hands_to`).
fn gc_encode_hands_to(encoder: &dyn Worker, prefill: &dyn Worker) -> bool {
    let runtime = prefill.metadata().spec.runtime_type;
    if !runtime.is_specified() || encoder.metadata().spec.runtime_type != runtime {
        return false;
    }
    match encode::encode_handoff(runtime) {
        Some(EncodeHandoff::PreparedInput) => {
            let e_contract = encoder
                .prepared_input()
                .and_then(|cap| encode::prepared_contract(cap, WorkerType::Encode));
            let p_contract = prefill
                .prepared_input()
                .and_then(|cap| encode::prepared_contract(cap, WorkerType::Prefill));
            matches!((e_contract, p_contract), (Some(a), Some(b)) if a == b)
        }
        Some(EncodeHandoff::Push) => encoder_feeds(encoder, prefill),
        Some(EncodeHandoff::Rendezvous) => true,
        None => false,
    }
}

/// Whether `encoders` admit any available or overload-lifted `(prefill, decode)`
/// pair in `PdPairIndex` (`pair_admitted_by`), mirroring `encode_selection_over`'s
/// gate before merging overloaded fallback encoders.
fn has_non_liveness_pd_pair(
    all_prefills: &[&dyn Worker],
    all_decodes: &[&dyn Worker],
    encoders: &[&dyn Worker],
    prefer_vision: bool,
    pairing: PdPairingMode,
) -> bool {
    let served = |worker: &dyn Worker| encoders.iter().any(|e| encoder_feeds(*e, worker));
    all_prefills.iter().copied().any(|p| {
        worker_admitted(p, true)
            && served(p)
            && all_decodes.iter().copied().any(|d| {
                worker_admitted(d, true)
                    && (!prefer_vision || selection_decode_vision(d))
                    && served(d)
                    && p.metadata().spec.runtime_type == d.metadata().spec.runtime_type
                    && PdWire::Grpc
                        .mismatch(p.pd_pairing(), d.pd_pairing(), pairing)
                        .is_none()
            })
    })
}

/// Decode candidates retained by Grand Central's first attempt (`encode_by_engine`
/// with `ruled`: runtime-specified, `PreparedInput` served by some registered
/// encoder in the unscoped pool `unscoped_grpc_encoders`, and `gc_stated_vision`
/// when `media_refs` carries vision pairs among served decodes under
/// `encoders.serves`).
fn grand_central_attempt1_decodes<'a>(
    all_prefills: &[&dyn Worker],
    all_decodes: &[&'a dyn Worker],
    scoped_grpc_encoders: &[&dyn Worker],
    unscoped_grpc_encoders: &[&dyn Worker],
    placement: EpdPlacementPolicy,
    media_refs: bool,
) -> Vec<&'a dyn Worker> {
    let member_encoders: Vec<&dyn Worker> = scoped_grpc_encoders
        .iter()
        .copied()
        .filter(|e| grpc_encode_candidate_matches(*e, media_refs, true))
        .collect();
    let served_decodes: Vec<&'a dyn Worker> = all_decodes
        .iter()
        .copied()
        .filter(|d| {
            let spec = &d.metadata().spec;
            spec.runtime_type.is_specified()
                && (encode::encode_handoff(spec.runtime_type) != Some(EncodeHandoff::PreparedInput)
                    || unscoped_grpc_encoders
                        .iter()
                        .any(|e| prepared_input::compatible(*e, *d)))
        })
        .collect();
    let any_vision_pair = media_refs
        && all_prefills.iter().copied().any(|p| {
            member_encoders.iter().any(|e| gc_encode_hands_to(*e, p))
                && served_decodes.iter().copied().any(|d| {
                    gc_stated_vision(d)
                        && PdWire::Grpc
                            .mismatch(p.pd_pairing(), d.pd_pairing(), placement.pairing)
                            .is_none()
                })
        });
    if !any_vision_pair {
        return served_decodes;
    }
    served_decodes
        .into_iter()
        .filter(|d| gc_stated_vision(*d))
        .collect()
}

/// Shared gRPC EPD encode-pipeline admission predicate parameterized by
/// `media_refs`, `encoder_capable`, `worker_compatible`, and `pair_fits` (so
/// prepared-input SGLang and non-SGLang EC-push/rendezvous share identical pool
/// filtering, open-class overload gating, `engine_decides`, and liveness
/// fallback semantics).
fn grpc_encode_pipeline_ready(
    workers: &[Arc<dyn Worker>],
    ctx: EpdPolicyContext<'_>,
    media_refs: bool,
    encoder_capable: impl Fn(&dyn Worker) -> bool,
    worker_compatible: impl Fn(&dyn Worker, &dyn Worker) -> bool,
    pair_fits: impl Fn(&dyn Worker, &dyn Worker, &dyn Worker) -> bool,
) -> bool {
    let classic_placement = ctx.placement;
    let engine_placement = ctx.effective_placement();
    let scoped = ctx.binding_scoped_workers(workers);
    let unscoped_grpc_encoders = collect_pool_workers(workers, RoutingPool::GrpcEncode);
    let unscoped_prefills = collect_pool_workers(workers, RoutingPool::GrpcPrefill);
    let unscoped_decodes = collect_pool_workers(workers, RoutingPool::GrpcDecode);
    let all_grpc_encoders = collect_pool_workers(scoped.as_ref(), RoutingPool::GrpcEncode);
    let all_encoders: Vec<&dyn Worker> = all_grpc_encoders
        .iter()
        .copied()
        .filter(|w| encoder_capable(*w))
        .collect();
    let all_prefills = collect_pool_workers(scoped.as_ref(), RoutingPool::GrpcPrefill);
    let all_decodes = collect_pool_workers(scoped.as_ref(), RoutingPool::GrpcDecode);

    let pipeline_with = |placement: EpdPlacementPolicy,
                         prefill_encoders: &[&dyn Worker],
                         prefills: &[&dyn Worker],
                         decodes: &[&dyn Worker]|
     -> bool {
        if prefill_encoders.is_empty() {
            return false;
        }
        let wire_can_pair = |p: &dyn Worker, d: &dyn Worker| {
            PdWire::Grpc
                .mismatch(p.pd_pairing(), d.pd_pairing(), placement.pairing)
                .is_none()
        };
        let can_pair = |p: &dyn Worker, d: &dyn Worker| {
            prefill_encoders
                .iter()
                .any(|e| worker_compatible(*e, p) && pair_fits(*e, p, d))
                && wire_can_pair(p, d)
        };
        // Mirror `placement`'s tier precedence (`overload` vs `relaxed_pair`'s
        // liveness fallback) across runtimes before checking `can_pair`.
        any_admitted_pd_pair(
            prefills,
            decodes,
            placement,
            true,
            |p| has_wire_partner(p, &all_decodes, PdWire::Grpc, placement.pairing),
            wire_can_pair,
            can_pair,
        )
    };

    let available_encoders: Vec<&dyn Worker> = all_encoders
        .iter()
        .copied()
        .filter(|w| w.is_available())
        .collect();
    let fallback_encoders = || -> Vec<&dyn Worker> {
        all_encoders
            .iter()
            .copied()
            .filter(|w| worker_admitted(*w, true))
            .collect()
    };
    let selection_registered: Vec<&dyn Worker> = unscoped_grpc_encoders
        .iter()
        .copied()
        .filter(|w| grpc_encode_candidate_matches(*w, media_refs, false))
        .collect();
    let selection_encoders = |lifted: bool| -> Vec<&dyn Worker> {
        selection_registered
            .iter()
            .copied()
            .filter(|w| {
                if lifted {
                    worker_admitted(*w, true)
                } else {
                    w.is_available()
                }
            })
            .collect()
    };
    let prefer_vision = media_refs && {
        let fed = |w: &dyn Worker| selection_registered.iter().any(|e| encoder_feeds(*e, w));
        unscoped_prefills.iter().copied().any(|p| {
            fed(p)
                && unscoped_decodes.iter().copied().any(|d| {
                    fed(d)
                        && selection_decode_vision(d)
                        && p.metadata().spec.runtime_type == d.metadata().spec.runtime_type
                        && PdWire::Grpc
                            .mismatch(p.pd_pairing(), d.pd_pairing(), classic_placement.pairing)
                            .is_none()
                })
        })
    };
    let selection_prefills = |encoders: &[&dyn Worker]| -> Vec<&dyn Worker> {
        all_prefills
            .iter()
            .copied()
            .filter(|p| encoders.iter().any(|e| encoder_feeds(*e, *p)))
            .collect()
    };
    let selection_decodes = |encoders: &[&dyn Worker]| -> Vec<&dyn Worker> {
        all_decodes
            .iter()
            .copied()
            .filter(|d| {
                (!prefer_vision || selection_decode_vision(*d))
                    && encoders.iter().any(|e| encoder_feeds(*e, *d))
            })
            .collect()
    };

    let selection_available = selection_encoders(false);
    // Shared `encode_selection_over` fallback decision (used by Classic and by
    // Grand Central attempt 2): lift/merge overloaded capable encoders when
    // shedding is off and `available_encode` is empty or holds no non-liveness pair.
    let merge_fallback = !classic_placement.overload_shed
        && (selection_available.is_empty()
            || !has_non_liveness_pd_pair(
                &unscoped_prefills,
                &unscoped_decodes,
                &selection_available,
                prefer_vision,
                classic_placement.pairing,
            ));

    if engine_placement.engine_decides {
        // Grand Central (`Engine::encode_pair`) evaluates encoder openness
        // against the active encode profile's hard filters and lifts overload
        // only when no encode class opens at all (`!side.encoders.any_open()`),
        // across registered encoders bound to the model's labels.
        let any_open_gc_encoder = all_grpc_encoders.iter().any(|w| {
            ctx.encode_worker_open(*w, false) && grpc_encode_candidate_matches(*w, media_refs, true)
        });
        let gc_open_encoders: Vec<&dyn Worker> = all_encoders
            .iter()
            .copied()
            .filter(|w| ctx.encode_worker_open(*w, false))
            .collect();
        let open_encoders = if !gc_open_encoders.is_empty() {
            gc_open_encoders
        } else if !engine_placement.overload_shed && !any_open_gc_encoder {
            let lifted: Vec<&dyn Worker> = all_encoders
                .iter()
                .copied()
                .filter(|w| ctx.encode_worker_open(*w, true))
                .collect();
            if lifted.is_empty() {
                return false;
            }
            lifted
        } else {
            return false;
        };
        let open_gc_encoders: Vec<&dyn Worker> = all_grpc_encoders
            .iter()
            .copied()
            .filter(|w| {
                grpc_encode_candidate_matches(*w, media_refs, true)
                    && ctx.encode_worker_open(*w, !any_open_gc_encoder)
            })
            .collect();
        let attempt1_prefills: Vec<&dyn Worker> = all_prefills
            .iter()
            .copied()
            .filter(|p| open_gc_encoders.iter().any(|e| gc_encode_hands_to(*e, *p)))
            .collect();
        let attempt1_decodes = grand_central_attempt1_decodes(
            &all_prefills,
            &all_decodes,
            &all_grpc_encoders,
            &unscoped_grpc_encoders,
            engine_placement,
            media_refs,
        );
        if pipeline_with(
            engine_placement,
            &open_encoders,
            &attempt1_prefills,
            &attempt1_decodes,
        ) {
            return true;
        }
        let attempt2_encoders = if merge_fallback {
            selection_encoders(true)
        } else {
            selection_available
        };
        let attempt2_prefills: Vec<&dyn Worker> = attempt1_prefills
            .iter()
            .copied()
            .filter(|p| attempt2_encoders.iter().any(|e| encoder_feeds(*e, *p)))
            .collect();
        return pipeline_with(
            engine_placement,
            &open_encoders,
            &attempt2_prefills,
            &selection_decodes(&attempt2_encoders),
        );
    }

    let prefill_encoders = if merge_fallback {
        fallback_encoders()
    } else {
        available_encoders
    };
    let eligible_encoders = if merge_fallback {
        selection_encoders(true)
    } else {
        selection_available
    };
    pipeline_with(
        classic_placement,
        &prefill_encoders,
        &selection_prefills(&eligible_encoders),
        &selection_decodes(&eligible_encoders),
    )
}

fn sglang_epd_text_pair_ready(workers: &[Arc<dyn Worker>], ctx: EpdPolicyContext<'_>) -> bool {
    let placement = ctx.effective_placement();
    let scoped = ctx.binding_scoped_workers(workers);
    let all_prefills = collect_pool_workers(scoped.as_ref(), RoutingPool::GrpcPrefill);
    let all_decodes = collect_pool_workers(scoped.as_ref(), RoutingPool::GrpcDecode);
    let wire_matches = |p: &dyn Worker, d: &dyn Worker| {
        PdWire::Grpc
            .mismatch(p.pd_pairing(), d.pd_pairing(), placement.pairing)
            .is_none()
    };
    any_admitted_pd_pair(
        &all_prefills,
        &all_decodes,
        placement,
        true,
        |p| has_wire_partner(p, &all_decodes, PdWire::Grpc, placement.pairing),
        wire_matches,
        |p, d| sglang_epd_text_pair_compatible(p, d, placement.pairing),
    )
}

#[cfg(test)]
#[path = "../../tests/unit/server/health/tests.rs"]
mod tests;

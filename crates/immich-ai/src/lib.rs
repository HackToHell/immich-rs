//! immich-ai: Immich-ML v2 client, partitioned halfvec embeddings, cluster-group face clustering, OCR, VLM, Smart Memories, Hybrid RRF.

pub mod duplicates;
pub mod faces;
pub mod memories;
pub mod ml_client;
pub mod ocr_caption;
pub mod registry;
pub mod search;

pub use duplicates::{
    DuplicateAssetSummary, DuplicateDetectionOptions, DuplicateDetectionService, DuplicateGroupDto,
    DuplicateResolutionAction,
};
pub use faces::{ClusteringResult, FaceClusteringService, MergeResult, UndoMergeResult};
pub use memories::{GeneratedMemorySummary, SmartMemoryGenerator, SmartMemoryOptions};
pub use ml_client::{ImmichMlHttpClient, MlClientConfig, SpaceModelPair};
pub use ocr_caption::{
    AssetCaptionRecord, AssetDetectionRecord, AssetOcrRecord, ObjectDetectionInput,
    OcrAndCaptionService,
};
pub use registry::{
    AiModelDto, AiModelRegistryService, AiTaskStatus, AssetAiStateDto, DistanceMetric,
    EmbeddingSpaceDto, EmbeddingTask, UpsertAiModelRequest,
};
pub use search::{EmbeddingAndHybridSearchService, EmbeddingModality, HybridSearchHit};

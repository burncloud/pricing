//! 七牛云模型清单适配。
//!
//! 对接公开接口 `GET https://api.qnaigc.com/v1/models`（无需鉴权），提供严格解析、
//! `pricing-fetch` 抓取源适配、前后清单在售变动对比与 `pricing-mapping` 批量映射入口。

#![forbid(unsafe_code)]

mod diff;
mod parse;
mod source;

use kernel::model::ChannelId;
use pricing_mapping::{MappingBatch, MappingTable};

pub use diff::{diff_model_lists, ModelListDiff};
pub use parse::{
    parse_qiniu_model_list, ParseError, QiniuModelEntry, QiniuModelList, QiniuServiceStatus,
};
pub use source::{QiniuChannelKey, QiniuModelListSource, QINIU_CHANNEL_KEY};

/// 七牛云渠道标识。
pub const QINIU_CHANNEL_ID: &str = "qiniu";
/// 七牛云模型清单抓取源默认标识。
pub const QINIU_MODEL_LIST_SOURCE_ID: &str = "qiniu-model-list";
/// 七牛云公开模型清单接口地址（无需鉴权）。
pub const QINIU_MODELS_URL: &str = "https://api.qnaigc.com/v1/models";

/// 将当前清单中在售（`service_status = "available"`）的七牛云模型交给 `pricing-mapping` 做精确映射。
#[must_use]
pub fn map_offered_models(table: &MappingTable, current: &QiniuModelList) -> MappingBatch {
    let channel = ChannelId(QINIU_CHANNEL_ID.to_owned());
    table.map_all(&channel, &current.offered_ids())
}

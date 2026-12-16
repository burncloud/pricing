use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;

use kernel::model::ChannelId;
use pricing_fetch::{FetchSource, SourceError, SourceId};

use crate::{parse_qiniu_model_list, QiniuModelList, QINIU_CHANNEL_ID};

/// 七牛云模型清单抓取源使用的有序渠道键，用于 `BTreeMap` 排序并精确映射为 [`ChannelId`]。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QiniuChannelKey(());
/// 七牛云模型清单抓取源固定的渠道键常量，对应 [`QINIU_CHANNEL_ID`]。
pub const QINIU_CHANNEL_KEY: QiniuChannelKey = QiniuChannelKey(());
impl QiniuChannelKey {
    /// 返回渠道标识字符串切片。
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        QINIU_CHANNEL_ID
    }
    /// 转换为 `kernel::model::ChannelId`。
    #[must_use]
    pub fn to_channel_id(self) -> ChannelId {
        ChannelId::new(QINIU_CHANNEL_ID.to_owned())
    }
}
impl fmt::Display for QiniuChannelKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(QINIU_CHANNEL_ID)
    }
}
/// 七牛云模型清单抓取源，注入异步拉取函数并实现 [`FetchSource`]。
#[derive(Debug)]
pub struct QiniuModelListSource<F> {
    id: SourceId,
    fetcher: F,
}
impl<F> QiniuModelListSource<F> {
    /// 使用抓取源标识与异步拉取函数构造七牛云模型清单抓取源。
    #[must_use]
    pub const fn new(id: SourceId, fetcher: F) -> Self {
        Self { id, fetcher }
    }
}
impl<F, Fut> FetchSource for QiniuModelListSource<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<String, String>> + Send,
{
    type Key = QiniuChannelKey;
    type Value = QiniuModelList;
    fn id(&self) -> &SourceId {
        &self.id
    }
    fn fetch(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<Self::Key, Self::Value>, SourceError>> + Send {
        let fut = (self.fetcher)();
        async move {
            let fetched = fut.await;
            let raw = fetched.map_err(SourceError::Fetch)?;
            let parsed = parse_qiniu_model_list(&raw);
            let list = parsed.map_err(|err| SourceError::Parse(err.to_string()))?;
            let mut records = BTreeMap::new();
            records.insert(QINIU_CHANNEL_KEY, list);
            Ok(records)
        }
    }
}

macro_rules! store_error {
    ($(
        $(#[$meta:meta])*
        pub $name:ident $(($(#[$field_meta:meta])* $field:ty))?
    );* $(;)?) => {
        /// 价格版本存储失败。
        ///
        /// 业务拒绝走 `PriceVersionError::Rejected`。本类型只描述绑定前的输入问题和存储失败。
        #[non_exhaustive]
        #[derive(Debug, thiserror::Error)]
        pub enum StoreError {
            $(
                $(#[$meta])*
                $name $(($(#[$field_meta])* $field))?,
            )*
        }
    };
}

store_error! {
    /// 字符串为空。
    #[error("字符串为空")]
    pub Empty;
    /// 字符串含有 `NUL`。
    #[error("字符串含有空字符")]
    pub Nul;
    /// 同一条 `TokenPrices` 的三项币种不同。
    #[error("同一条价格的币种不一致")]
    pub MixedCurrency;
    /// 纳单位或折扣的分子、分母大于 `i64::MAX`。
    #[error("整数超出数据库能存的范围")]
    pub MinorOutOfRange;
    /// 插入的 `effective_at` 大于 `i64::MAX`。
    #[error("生效时间超出数据库能存的范围")]
    pub ClockOutOfRange;
    /// 版本 ID 已经存在。
    #[error("版本 ID 已存在")]
    pub DuplicateId;
    /// 读到的币种、纳单位、折扣或范围无法还原成契约类型。
    #[error("存储的价格版本无法还原")]
    pub Corrupt;
    /// 数据库返回了错误。
    #[error("数据库错误")]
    pub Database(#[source] Box<sqlx::Error>);
    /// 迁移没有完成。
    #[error("迁移失败")]
    pub Migrate(#[source] Box<sqlx::migrate::MigrateError>);
}

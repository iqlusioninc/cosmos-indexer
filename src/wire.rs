#[derive(Clone, PartialEq, prost::Message)]
pub struct SyncRequest {
    #[prost(bytes, repeated, tag = "1")]
    pub addr_keys: Vec<Vec<u8>>,
    #[prost(uint64, tag = "2")]
    pub known_global_seq: u64,
    #[prost(uint32, tag = "3")]
    pub known_denom_dict_ver: u32,
    #[prost(bool, tag = "4")]
    pub include_journeys: bool,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct SyncResponse {
    #[prost(int32, tag = "1")]
    pub status: i32,
    #[prost(uint64, tag = "2")]
    pub global_seq: u64,
    #[prost(message, repeated, tag = "3")]
    pub chains: Vec<ChainDelta>,
    #[prost(message, repeated, tag = "4")]
    pub active_journeys: Vec<CrossChainJourney>,
    #[prost(message, repeated, tag = "5")]
    pub val_rates: Vec<ValRewardRate>,
    #[prost(uint32, repeated, tag = "6")]
    pub degraded_chains: Vec<u32>,
    #[prost(uint32, tag = "7")]
    pub denom_dict_ver: u32,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct ChainDelta {
    #[prost(bytes, tag = "1")]
    pub addr_key: Vec<u8>,
    #[prost(uint32, tag = "2")]
    pub chain_id: u32,
    #[prost(message, repeated, tag = "3")]
    pub balances: Vec<Balance>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct Balance {
    #[prost(uint32, tag = "1")]
    pub denom_id: u32,
    #[prost(bytes, tag = "2")]
    pub amount: Vec<u8>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct ValRewardRate {
    #[prost(uint32, tag = "1")]
    pub chain_id: u32,
    #[prost(bytes, tag = "2")]
    pub validator: Vec<u8>,
    #[prost(bytes, tag = "3")]
    pub reward_ratio: Vec<u8>,
    #[prost(uint32, tag = "4")]
    pub commission_bps: u32,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct CrossChainJourney {
    #[prost(bytes, tag = "1")]
    pub uid: Vec<u8>,
    #[prost(bytes, repeated, tag = "2")]
    pub addr_keys: Vec<Vec<u8>>,
    #[prost(string, tag = "3")]
    pub stage: String,
    #[prost(bytes, tag = "4")]
    pub cctp_id: Vec<u8>,
    #[prost(bytes, tag = "5")]
    pub ibc_id: Vec<u8>,
    #[prost(bool, tag = "6")]
    pub terminal: bool,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct DenomMeta {
    #[prost(uint32, tag = "1")]
    pub denom_id: u32,
    #[prost(uint32, tag = "2")]
    pub chain_id: u32,
    #[prost(string, tag = "3")]
    pub raw_denom: String,
    #[prost(uint32, tag = "4")]
    pub decimals: u32,
    #[prost(string, tag = "5")]
    pub lifecycle: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub struct BlockFrame {
    #[prost(uint64, tag = "1")]
    pub global_seq: u64,
    #[prost(uint32, tag = "2")]
    pub chain_id: u32,
    #[prost(uint64, tag = "3")]
    pub height: u64,
    #[prost(message, repeated, tag = "4")]
    pub changes: Vec<ChainDelta>,
    #[prost(message, repeated, tag = "5")]
    pub journeys: Vec<CrossChainJourney>,
    #[prost(uint32, tag = "6")]
    pub denom_dict_ver: u32,
}

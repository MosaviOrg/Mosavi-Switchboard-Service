package rum

import "encoding/json"

type CreateChatOk struct {
	RoomID           string `json:"room_id" validate:"required,number"`
	Token            string `json:"token"`
	DailyRoomURL     string `json:"daily_room_url"`
	TokenExpiredTime int64  `json:"token_expired_time"`
}

type WsResponse struct {
	Cmd       string `json:"cmd"`
	Ok        bool   `json:"ok"`
	Data      any    `json:"data"`
	ErrorCode int32  `json:"error_code"`
	ErrorMsg  string `json:"error_msg,omitempty"`
}

type ChatReq struct {
	Pubkey    string `json:"pubkey" validate:"required,hexadecimal,len=64"`
	DeviceOs  string `json:"os"`
	Version   string `json:"app_version"`
	CreatedAt int64  `json:"created_at" validate:"required,gt=0"`
	RoomId    string `json:"room_id,omitempty"`
	ChatId    string `json:"chat_id" validate:"required,hexadecimal,len=64"`
	ChatType  int    `json:"chat_type" validate:"required,oneof=1 2"`
	IsVideo   bool   `json:"is_video,omitempty"`
	UUID      string `json:"uuid,omitempty" validate:"omitempty,uuid"`
	IsVoip    bool   `json:"is_voip,omitempty"`
}

type RestoreCallReq struct {
	DisplayName string `json:"display_name" validate:"" mod:"trim" form:"display_name"`
	AvatarURL   string `json:"avatar_url" validate:"" form:"avatar_url"`
}

type RestoreCallRes struct {
	Ok               bool   `json:"ok"`
	Reason           string `json:"reason,omitempty"`
	TokenExpiredTime int64  `json:"token_expired_time"`
	Token            string `json:"token,omitempty"`
}

type CreateChatReq struct {
	DisplayName string `json:"display_name" validate:"required" mod:"trim" form:"display_name"`
	// May be empty; when empty the default configured on the server is used
	AvatarURL  string `json:"avatar_url" validate:"" form:"avatar_url"`
	PeerPubkey string `json:"peer_pubkey" validate:"required,hexadecimal,len=64"`
	CreatedAt  int64  `json:"created_at" validate:"required,gt=0"`
}

type CreateCallFailed struct {
	Code   int    `json:"code" validate:"required, oneof=0 1 2 3"`
	Reason string `json:"reason" validate:""`
	// The callee is in a call / already in a call on another device
	ToastKey string `json:"toast_key" validate:"oneof=video_call_toast_on_call_block video_call_toast_device_block"`
}

type CreateChatRes struct {
	Content *CreateChatOk     `json:"content,omitempty"`
	Error   *CreateCallFailed `json:"error,omitempty"`
}

type AcceptChatReq struct {
	RoomID      string `json:"room_id" validate:""`
	DisplayName string `json:"display_name" validate:"" mod:"trim" form:"display_name"`
	AvatarURL   string `json:"avatar_url" validate:"" form:"avatar_url"`
	PeerPubkey  string `json:"peer_pubkey" validate:""`
}

type AcceptCallOK struct {
	TokenExpiredTime int64  `json:"token_expired_time"`
	DailyRoomURL     string `json:"daily_room_url"`
	Token            string `json:"token"`
}

type AcceptCallFailed struct {
	Code   int    `json:"code" validate:"required"`
	Reason string `json:"reason" validate:""`
	// The caller has cancelled or the call was interrupted
	ToastKey string `json:"toast_key" validate:"oneof=video_call_toast_failed_to_create_call bad_request"`
}

type AcceptChatRes struct {
	Content *AcceptCallOK     `json:"content,omitempty"`
	Error   *AcceptCallFailed `json:"error,omitempty"`
}

type RejectChatReq struct {
	RoomID     string `json:"room_id" validate:""`     //number
	PeerPubkey string `json:"peer_pubkey" validate:""` //`validate:"hexadecimal,len=64"`
}

type RejectChatRes struct {
	Ok bool `json:"ok"`
}

type CancelChatReq struct {
	RoomID string `json:"room_id" validate:""`
	Reason string `json:"reason"`
}

type CancelChatRes struct {
	Ok     bool   `json:"ok"`
	Reason string `json:"reason"`
}

type EndChatReq struct {
	RoomID string `json:"room_id" validate:""`
	Reason string `json:"reason"`
}

type EndChatRes struct {
	Ok bool `json:"ok"`
}

type SyncStateReq struct{}

// SyncStateNotify returns the state of the peer to the client on a ping message; it is also sent when the peer opens or closes
type SyncStateNotify struct {
	FrontOffline int64  `json:"front_offline_time"` // last activity time of the caller, in seconds
	ToastKey     string `json:"toast_key"`
}

type DuplicateNotify struct {
	ToastKey string `json:"toast_key" validate:"oneof=video_call_toast_on_call_block video_call_toast_device_block"`
}

type EmptyMsgNotify struct {
}

type CancelChatNotify struct {
	RoomID string `json:"room_id"`
	Reason string `json:"reason"`
}

type GroupChatReq struct {
	Pubkey    string   `json:"pubkey" validate:"required,hexadecimal,len=64"`
	DeviceOs  string   `json:"os"`
	Version   string   `json:"app_version"`
	CreatedAt int64    `json:"created_at" validate:"required,gt=0"`
	RoomId    string   `json:"room_id"`
	ChatId    string   `json:"chat_id" validate:"required"`
	AddList   []string `json:"add_list"`
	UUID      string   `json:"uuid,omitempty" validate:"omitempty,uuid"`
	IsVoip    bool     `json:"is_voip,omitempty"`
}

// RoomInfo room information
type RoomInfo struct {
	MemberStatus     []Member `json:"member_status"`
	ChatType         int      `json:"chat_type"`
	RoomID           string   `json:"room_id"`
	ChatId           string   `json:"chat_id" validate:"required"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
	CallerPubkey     string   `json:"caller_pubkey"`
	CallerUserAgent  string   `json:"caller_user_agent"`
}

type DmRoomInfo struct {
	MemberStatus     []Member `json:"member_status"`
	ChatType         int      `json:"chat_type"`
	CallerPubkey     string   `json:"caller"`
	CalleePubkey     string   `json:"callee"`
	RoomID           string   `json:"room_id"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
	IsVideo          bool     `json:"is_video"`
}

type DmInfo struct {
	MemberStatus     []Member `json:"member_status"`
	ChatType         int      `json:"chat_type"`
	CallerPubkey     string   `json:"caller_pubkey"`
	RoomID           string   `json:"room_id"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
}

type RoomInfoBroadcast struct {
	MemberStatus     []Member `json:"member_status"`
	RoomID           string   `json:"room_id"`
	ChatId           string   `json:"chat_id" validate:"required"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
	CallerPubkey     string   `json:"caller_pubkey"`
}

type DmInfoBroadcast struct {
	MemberStatus     []Member `json:"member_status"`
	CallerPubkey     string   `json:"caller_pubkey"`
	RoomID           string   `json:"room_id"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
}

// Member member information
type Member struct {
	Pubkey string `json:"pubkey"`
	Status string `json:"status"`
}

type MemberSort struct {
	Pubkey    string `json:"pubkey"`
	Status    string `json:"status"`
	TimeStamp int64  `json:"timestamp"`
}

type GroupChatResp struct {
	ToastKey string `json:"toast_key"`
}

type CreateGroupChatResp struct {
	ToastKey         string   `json:"toast_key"`
	MemberStatus     []Member `json:"member_status"`
	RoomID           string   `json:"room_id"`
	ChatId           string   `json:"chat_id" validate:"required"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
	CallerPubkey     string   `json:"caller_pubkey"`
}

type ChatInfo struct {
	RoomID           string   `json:"room_id" validate:"required,number"`
	DailyRoomURL     string   `json:"daily_room_url"`
	Token            string   `json:"token"`
	TokenExpiredTime int64    `json:"token_expired_time"`
	ToastKey         string   `json:"toast_key"`
	CallerPubkey     string   `json:"caller"`
	CalleePubkey     string   `json:"callee"`
	MemberStatus     []Member `json:"member_status"`
}

type EmptyMsg struct {
}

type PushGroupCallMessage struct {
	MsgType          int      `json:"msgType"`
	ChatId           string   `json:"chatId"`
	ChatType         int      `json:"chatType"`
	UserName         string   `json:"username"`
	GroupName        string   `json:"groupName"`
	Content          string   `json:"content"`
	EventId          string   `json:"eventId"`
	Members          []string `json:"members"`
	ShouldRing       bool     `json:"shouldRing"`
	Extra            string   `json:"extra"`
	VoipData         string   `json:"voipData"`
	PushVoipTarget   string   `json:"pushVoipTarget"`
	OperateDeviceIDS []string `json:"operateDeviceIDS"`
}

type PushDMCallMessage struct {
	MsgType          int      `json:"msgType"`
	ChatId           string   `json:"chatId"`
	ChatType         int      `json:"chatType"`
	UserName         string   `json:"username"`
	Content          string   `json:"content"`
	EventId          string   `json:"eventId"`
	ShouldRing       bool     `json:"shouldRing"`
	Extra            string   `json:"extra"`
	VoipData         string   `json:"voipData"`
	PushVoipTarget   string   `json:"pushVoipTarget"`
	OperateDeviceIDS []string `json:"operateDeviceIDS"`
}

type DMExtra struct {
	ChatCallState string `json:"chat_call_state"`
	ChatCallType  string `json:"chat_call_type"`
	Duration      int64  `json:"duration"`
	Caller        string `json:"caller"`
	Callee        string `json:"callee"`
}

type GroupExtra struct {
	ChatCallState string `json:"chat_call_state"`
	ChatCallType  string `json:"chat_call_type"`
	Caller        string `json:"caller"`
}

type VoipData struct {
	UUID   string `json:"uuid"`
	Handle string `json:"handle"`
	Type   string `json:"type"`
}

// ForwardMsgApiReq request envelope of the API layer
type ForwardMsgApiReq struct {
	ToPubkeys []string        `json:"to_pubkeys" validate:"required,hexadecimal,len=64"`
	Data      json.RawMessage `json:"data" validate:"required"`
}

// ForwardMsgReq data structure pushed to clients
type ForwardMsgReq struct {
	Category      string          `json:"category"`
	EncryptKey    string          `json:"encrypt_key,omitempty"`
	Data          json.RawMessage `json:"data" validate:"required"`
	TargetPubkeys []string        `json:"target_pubkeys" validate:"required"`
}

// SwitchboardClientMsg is a client-originated payload for routing to services.
type SwitchboardClientMsg struct {
	Category   string          `json:"category"`
	EncryptKey string          `json:"encrypt_key,omitempty"`
	Data       json.RawMessage `json:"data"`
}

// SwitchboardClientEnvelope is forwarded to internal services.
type SwitchboardClientEnvelope struct {
	Type       string          `json:"type"`
	Pubkey     string          `json:"pubkey"`
	DeviceId   string          `json:"device_id,omitempty"`
	Category   string          `json:"category"`
	EncryptKey string          `json:"encrypt_key,omitempty"`
	Data       json.RawMessage `json:"data"`
	Timestamp  int64           `json:"timestamp"`
}

// SwitchboardPresenceEvent notifies services of client presence changes.
// Environment carries the UA `Environment/` token (currently only "pre" or
// "", empty meaning normal/prod). Switchboard routes the event so a service
// only receives presence from clients in its own environment: pre- prefixed
// service categories get pre clients, base categories get prod clients.
type SwitchboardPresenceEvent struct {
	Type        string `json:"type"`
	Event       string `json:"event"`
	Pubkey      string `json:"pubkey"`
	DeviceId    string `json:"device_id,omitempty"`
	Environment string `json:"environment,omitempty"`
	Timestamp   int64  `json:"timestamp"`
}

// CallSignalPayload is the structure carried in SwitchboardClientMsg.Data for the call-signal category,
// used in both directions - SwitchboardClientMsg itself stays generic, without call-signal specific fields:
//
//	client->server: the sender fills recipient_pubkey (+ optional recipient_device_id) and the ct ciphertext;
//	server->client: the server injects the authenticated from (cannot be forged; a from sent by the sender is ignored) and passes ct through unchanged.
//
// Ct is a NIP-44 ciphertext, kept opaque as json.RawMessage; the server does not parse it.
type CallSignalPayload struct {
	RecipientPubkey   string          `json:"recipient_pubkey,omitempty"`
	RecipientDeviceID string          `json:"recipient_device_id,omitempty"`
	From              string          `json:"from,omitempty"`
	Ct                json.RawMessage `json:"ct"`
}

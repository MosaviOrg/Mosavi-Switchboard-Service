package req

type PostToSlackRequest struct {
	Text   string   `json:"text"`
	Blocks []Blocks `json:"blocks"`
}

type Blocks struct {
	Text      BlockText `json:"text"`
	BlockType string    `json:"type"`
	BlockID   string    `json:"block_id,omitempty"`
}

type BlockText struct {
	Text          string `json:"text"`
	BlockTextType string `json:"type"`
}

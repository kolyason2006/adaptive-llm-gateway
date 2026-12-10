package inference

import "time"

const SampleInterval = 250 * time.Millisecond
const MaxSampleAge = 750 * time.Millisecond

type Load struct {
	Active int       `json:"active"`
	At     time.Time `json:"at"`
}

func RedisKey(id string) string { return "llm-gateway:inference-load:" + id }

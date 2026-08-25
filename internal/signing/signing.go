package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

const Header = "X-Relaycore-Signature"

var ErrMalformed = errors.New("signing: malformed signature")

func Sign(secret string, timestamp time.Time, body []byte) string {
	seconds := timestamp.UTC().Unix()
	payload := strconv.FormatInt(seconds, 10) + "." + string(body)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(payload))
	return "t=" + strconv.FormatInt(seconds, 10) + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

func Verify(secret, signature string, body []byte, now time.Time, tolerance time.Duration) error {
	parts := strings.Split(signature, ",")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "t=") || !strings.HasPrefix(parts[1], "v1=") {
		return ErrMalformed
	}
	seconds, err := strconv.ParseInt(strings.TrimPrefix(parts[0], "t="), 10, 64)
	if err != nil {
		return ErrMalformed
	}
	timestamp := time.Unix(seconds, 0).UTC()
	if tolerance > 0 {
		delta := now.Sub(timestamp)
		if delta < 0 {
			delta = -delta
		}
		if delta > tolerance {
			return errors.New("signing: timestamp outside tolerance")
		}
	}
	expected := Sign(secret, timestamp, body)
	if !hmac.Equal([]byte(expected), []byte(signature)) {
		return errors.New("signing: signature mismatch")
	}
	return nil
}

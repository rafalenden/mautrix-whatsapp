// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// An edit is a message of its own on WhatsApp, with its own ID, and once a
// message has been edited, receipts name the edit. The bridge keeps only the
// message that was edited, with its edits' IDs in its metadata, so a receipt
// for an edit is looked up there.

// The message's metadata is JSON, in which an edit's ID stands in quotes.
const findEditedMessageQuery = `
	SELECT id FROM message
	WHERE bridge_id=$1 AND room_id=$2 AND room_receiver=$3 AND CAST(metadata AS TEXT) LIKE $4
`

// editIDPattern is what a message's metadata is like when it may list the given
// ID among its edits. Empty for an ID that can't be searched for safely.
func editIDPattern(id types.MessageID) string {
	if id == "" || strings.ContainsAny(id, `%_\"`) {
		return ""
	}
	return `%"` + id + `"%`
}

// isEditOf says whether a message's metadata lists the given ID as an edit of it.
func isEditOf(metadata any, id types.MessageID) bool {
	meta, ok := metadata.(*waid.MessageMetadata)
	return ok && meta != nil && slices.Contains(meta.Edits, id)
}

// noteEdit keeps an edit's ID with the message it edits. The caller saves it.
func noteEdit(target *database.Message, id types.MessageID) {
	meta, ok := target.Metadata.(*waid.MessageMetadata)
	if !ok || meta == nil || slices.Contains(meta.Edits, id) {
		return
	}
	meta.Edits = append(meta.Edits, id)
}

// editedMessage returns the message that a receipt's target is an edit of, or
// nothing when the target is a message the bridge has, or isn't a known edit.
// known are the IDs the target would have as a message of its own.
func (wa *WhatsAppClient) editedMessage(ctx context.Context, chat types.JID, id types.MessageID, known []networkid.MessageID) networkid.MessageID {
	log := zerolog.Ctx(ctx)
	db := wa.Main.Bridge.DB
	portalKey := wa.makeWAPortalKey(chat)
	for _, target := range known {
		msg, err := db.Message.GetFirstPartByID(ctx, portalKey.Receiver, target)
		if err != nil {
			log.Err(err).Str("target_id", string(target)).Msg("Failed to get receipt target message")
			return ""
		} else if msg != nil {
			return ""
		}
	}
	pattern := editIDPattern(id)
	if pattern == "" {
		return ""
	}
	rows, err := db.Query(ctx, findEditedMessageQuery, db.BridgeID, portalKey.ID, portalKey.Receiver, pattern)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			log.Err(err).Str("edit_id", id).Msg("Failed to find the message a receipt's target edits")
		}
		return ""
	}
	var candidates []networkid.MessageID
	for rows.Next() {
		var candidate networkid.MessageID
		if err = rows.Scan(&candidate); err != nil {
			break
		}
		candidates = append(candidates, candidate)
	}
	if closeErr := rows.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = rows.Err()
	}
	if err != nil {
		log.Err(err).Str("edit_id", id).Msg("Failed to read the message a receipt's target edits")
		return ""
	}
	for _, candidate := range candidates {
		msg, err := db.Message.GetFirstPartByID(ctx, portalKey.Receiver, candidate)
		if err != nil {
			log.Err(err).Str("target_id", string(candidate)).Msg("Failed to get edited message for receipt")
			return ""
		} else if msg != nil && isEditOf(msg.Metadata, id) {
			return candidate
		}
	}
	return ""
}

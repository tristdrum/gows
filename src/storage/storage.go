package storage

import (
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type Storage struct {
	StatusHistory        StatusHistoryStorage
	StatusReceipts       StatusReceiptStorage
	Messages             MessageStorage
	Contacts             ContactStorage
	Chats                ChatStorage
	Groups               GroupStorage
	ChatEphemeralSetting ChatEphemeralSettingStorage
	ChatReadState        ChatReadStateStorage
	Labels               LabelStorage
	LabelAssociations    LabelAssociationStorage
	Lidmap               LidmapStorage
}

type MessageStorage interface {
	UpsertOneMessage(msg *StoredMessage) error
	// UpdateMessageStatus advances only an existing message; it never recreates deleted content.
	UpdateMessageStatus(id types.MessageID, status Status) error
	GetLastMessagesInChats(filter ChatFilter, sortBy Sort, pagination Pagination, merge bool) ([]*StoredMessage, error)
	GetAllMessages(filters MessageFilter, sortBy Sort, pagination Pagination, merge bool) ([]*StoredMessage, error)
	GetChatMessages(jid types.JID, filters MessageFilter, pagination Pagination, merge bool) ([]*StoredMessage, error)
	// GetMessage fetches a message by ID without retries.
	GetMessage(id types.MessageID) (*StoredMessage, error)
	// GetMessageWithRetries fetches a message by ID with retries.
	GetMessageWithRetries(id types.MessageID) (*StoredMessage, error)
	DeleteChatMessages(jid types.JID, deleteBefore time.Time) error
	DeleteMessage(id types.MessageID) error
	// CountInboundMessagesAfter returns exact post-watermark counts. A missing
	// map entry means the numeric count is unavailable or boundary-ambiguous;
	// a present zero means the count is authoritatively zero.
	CountInboundMessagesAfter(states map[string]*StoredChatReadState, merge bool) (map[string]uint64, error)
}

type GroupStorage interface {
	FetchGroups(force bool) error
	UpdateGroup(update *events.GroupInfo) error
	UpsertOneGroup(group *types.GroupInfo) error
	GetAllGroups(sort Sort, pagination Pagination) ([]*types.GroupInfo, error)
	GetGroup(jid types.JID) (*types.GroupInfo, error)
	DeleteGroup(jid types.JID) error
	DeleteGroups() error
}

type ContactStorage interface {
	GetContact(user types.JID) (*StoredContact, error)
	GetAllContacts(sortBy Sort, pagination Pagination) ([]*StoredContact, error)
}

type ChatStorage interface {
	GetChats(filter ChatFilter, sortBy Sort, pagination Pagination, merge bool) ([]*StoredChat, error)
}

type ChatReadStateStorage interface {
	UpsertChatReadState(state *StoredChatReadState) (bool, error)
	ApplyChatReadEvent(event ChatReadEvent) (bool, error)
	GetChatReadStates(jids []types.JID, merge bool) (map[string]*StoredChatReadState, error)
	DeleteChatReadState(jid types.JID) error
}

type ChatEphemeralSettingStorage interface {
	GetChatEphemeralSetting(id types.JID) (*StoredChatEphemeralSetting, error)
	UpdateChatEphemeralSetting(setting *StoredChatEphemeralSetting) error
	DeleteChatEphemeralSetting(id types.JID, deleteBefore time.Time) error
}

type LabelStorage interface {
	GetAllLabels() ([]*Label, error)
	GetLabelById(id string) (*Label, error)
	UpsertLabel(label *Label) error
	DeleteLabel(id string) error
}

type LabelAssociationStorage interface {
	GetJIDsByLabelID(labelID string) ([]types.JID, error)
	GetLabelIDsByJID(jid types.JID) ([]string, error)
	AddAssociation(jid types.JID, labelID string) error
	RemoveAssociation(jid types.JID, labelID string) error
}

type LidmapStorage interface {
	// GetAllLidMap returns all lid/pn pairs from the database as an array of LidmapEntry
	GetAllLidMap() ([]LidmapEntry, error)
	// GetLidCount returns the count of lids in the database
	GetLidCount() (int, error)
}

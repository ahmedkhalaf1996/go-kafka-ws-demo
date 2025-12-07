package realtime

import (
	"go-kafka-ws-demo/kafka"
	"log"
	"sync"

	"github.com/gofiber/websocket/v2"
)

type NotificationHub struct {
	mu                  sync.RWMutex
	clients             map[string]*NotificationClient
	nodeID              string
	notificationManager *kafka.NotificationManager
}

func NewNotificationHub(KafkaAddr, nodeID string) (*NotificationHub, error) {
	log.Printf("%s Initilizing notificationhub..", nodeID)

	hub := &NotificationHub{
		clients: make(map[string]*NotificationClient),
		nodeID:  nodeID,
	}

	notificationManger, err := kafka.NewNotificationManager(KafkaAddr, nodeID, hub)
	if err != nil {
		return nil, err
	}

	hub.notificationManager = notificationManger
	log.Printf("%s Notification Hub ready", nodeID)
	return hub, nil
}

func (h *NotificationHub) RegisterClient(userID string, conn *websocket.Conn) *NotificationClient {
	h.mu.Lock()
	defer h.mu.Unlock()

	client := &NotificationClient{
		UserID: userID,
		Conn:   conn,
		Send:   make(chan interface{}, 256),
		closed: false,
	}

	h.clients[userID] = client
	log.Printf("Noficiation User %s Connected on node %s", userID, h.nodeID)
	return client
}

func (h *NotificationHub) UnregisterClient(userID string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if client, ok := h.clients[userID]; ok {
		client.mu.Lock()
		if !client.closed {
			close(client.Send)
			client.closed = true
		}
		client.mu.Unlock()

		delete(h.clients, userID)
		log.Printf("Noficiation user %s dissconneted form node %s", userID, h.nodeID)
	}
}

// DeliverNotification
func (h *NotificationHub) DeliverNotification(notif *kafka.Notification) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	response := map[string]interface{}{
		"type": "notification",
		"data": notif,
	}

	if client, ok := h.clients[notif.UserID]; ok {
		client.mu.Lock()
		if !client.closed {
			select {
			case client.Send <- response:
				log.Printf("Notification Deliverd to %s %s ", notif.UserID, notif.Title)
			default:
				log.Printf("Nofication cahnnel full for user %s", notif.UserID)
			}
		}
		client.mu.Unlock()
	} else {
		log.Printf("Nofifcation user %s not coennected to this node ", notif.UserID)
	}

}

func (h *NotificationHub) SendNotification(notif *kafka.Notification) error {
	return h.notificationManager.PublishNotification(notif)
}

func (h *NotificationHub) GetConnectedUsers() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	users := make([]string, 0, len(h.clients))
	for userID := range h.clients {
		users = append(users, userID)
	}
	return users
}

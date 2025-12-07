package main

import (
	"flag"
	"go-kafka-ws-demo/kafka"
	"go-kafka-ws-demo/realtime"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/fiber/v2/middleware/recover"
)

func main() {
	nodeID := flag.String("node", "node-1", "not id for this instance")
	port := flag.String("port", "3000", "port to listen on")
	kafkaAddr := flag.String("kafka", "127.0.0.1:29092", "kafka address")
	flag.Parse()

	// wait fo kafka to be ready
	if err := kafka.WaitForKafka(*kafkaAddr, 30*time.Second); err != nil {
		log.Fatalf("kafka not ready: %v", err)
	}

	// app
	app := fiber.New(fiber.Config{
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	})

	app.Use(logger.New())
	app.Use(recover.New())
	app.Use(cors.New(cors.Config{
		AllowOrigins: "*",
		AllowHeaders: "Origin, Content-type, Accept",
	}))

	// Create Chat hub
	chatHub, err := realtime.NewChatHub(*kafkaAddr, *nodeID)
	if err != nil {
		log.Fatalf("faild to create chat hub: %v", err)
	}

	// Create Heatbeat manager
	heartbeatmgr, err := kafka.NewHeartbeatManager(*kafkaAddr, *nodeID, chatHub)
	if err != nil {
		log.Fatalf("Faild to create heatbeat manager:%v ", err)
	}

	// create notifcaion hub
	notifHub, err := realtime.NewNotificationHub(*kafkaAddr, *nodeID)
	if err != nil {
		log.Fatalf("Faild to create notifiaction hub.. : %v", err)
	}

	// ========== Chat Routes ================ //
	app.Get("/ws/:userID", chatHub.HandleClient)

	app.Get("/api/users/online", func(c *fiber.Ctx) error {
		users := chatHub.GetOnlineUsers()
		return c.JSON(users)
	})

	// ========== Notification Routes Starts ================ //
	app.Get("/notification/ws/:userID", notifHub.HandleNotificationClient)

	// RestApi to send notificatins
	app.Post("/api/notifications/send", func(c *fiber.Ctx) error {
		var notif kafka.Notification
		if err := c.BodyParser(&notif); err != nil {
			return c.Status(400).JSON(fiber.Map{
				"errro": "Invalid request body",
			})
		}

		if notif.UserID == "" {
			return c.Status(400).JSON(fiber.Map{
				"errro": "user_id is reqirued",
			})
		}

		if notif.Title == "" {
			return c.Status(400).JSON(fiber.Map{
				"errro": "title is reqirued",
			})
		}

		if err := notifHub.SendNotification(&notif); err != nil {
			log.Printf("Faild to sned notifacations: %v", err)
			return c.Status(5000).JSON(fiber.Map{
				"error": "Faild to send notifcaiton",
			})
		}

		return c.JSON(fiber.Map{
			"success":         true,
			"message":         "nofitication sent",
			"notification_id": notif.ID,
		})
	})

	// ========== Notification Routes Ends ================ //

	// ==== graful shutdown ==== //
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGALRM)

	go func() {
		<-sigchan
		log.Println("Shutting down gracfully...")

		heartbeatmgr.Stop()
		chatHub.Close()
		notifHub.Close()
		app.ShutdownWithTimeout(10 * time.Second)
	}()

	log.Printf("Server Starting on :%s", *port)
	if err := app.Listen(":" + *port); err != nil {
		log.Fatal(err)
	}
}

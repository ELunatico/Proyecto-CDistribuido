package config

import (
	"fmt"
	"log"
	"os"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

var DB *gorm.DB

func ConectarBaseDeDatos() {
	host := os.Getenv("DB_HOST")
	if host == "" {
		host = "db-postgres"
	}

	dsn := fmt.Sprintf("host=%s user=postgres password=root dbname=churn_db port=5432 sslmode=disable TimeZone=America/Mexico_City", host)

	for {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
		if err == nil {
			log.Println("Conectado a Postgres")
			DB = db
			return
		}
		log.Println("Esperando Postgres:", err)
		time.Sleep(3 * time.Second)
	}
}

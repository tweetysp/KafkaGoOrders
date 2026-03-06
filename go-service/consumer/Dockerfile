FROM golang:1.24.3

WORKDIR /app

# Копируем go.mod и go.sum
COPY go.mod go.sum ./
RUN go mod download

# Копируем исходный код
COPY main.go ./main.go

# Собираем эмулятор
RUN go build -o consumer

CMD ["./consumer"]

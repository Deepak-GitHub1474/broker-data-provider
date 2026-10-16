FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /broker-data-provider ./cmd/broker-data-provider

FROM gcr.io/distroless/static
COPY --from=build /broker-data-provider /broker-data-provider
ENTRYPOINT ["/broker-data-provider"]

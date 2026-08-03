FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /auction-service ./cmd/auction-service

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /auction-service /auction-service
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/auction-service"]

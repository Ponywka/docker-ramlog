FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags=-s -o /ramlog .

FROM scratch
COPY --from=build /ramlog /ramlog

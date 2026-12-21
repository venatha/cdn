FROM golang:alpine AS builder

# api, distributor, agent or edge
ARG BINARY
ARG TARGETARCH

ENV GO111MODULE=on \
    CGO_ENABLED=0 \
    GOOS=linux \
    GOARCH=${TARGETARCH}

RUN apk add --no-cache libcap

WORKDIR /build

COPY go.mod .
COPY go.sum .
COPY go-core-libs ./go-core-libs

RUN go mod download

COPY . .

RUN go build -v -o /dist/server ./cmd/${BINARY}/.

# Lets the edge bind ports 80 and 443 and the agent add local routes for the anycast prefixes as a non-root
# user. Only those two, since a binary with file capabilities can't run in a container that drops all
# capabilities and disallows privilege escalation.
RUN if [ "${BINARY}" = "edge" ]; then setcap cap_net_bind_service=+ep /dist/server; fi
RUN if [ "${BINARY}" = "agent" ]; then setcap cap_net_admin=+ep /dist/server; fi

FROM gcr.io/distroless/static
COPY --from=builder /dist/server /
ENTRYPOINT ["/server"]

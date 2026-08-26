FROM golang:1.22

ENV GOTOOLCHAIN=local
ENV CGO_ENABLED=1

WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . /src
RUN go build ./...

CMD ["bash"]

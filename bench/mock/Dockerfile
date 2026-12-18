FROM golang:1-alpine AS build
WORKDIR /src
COPY main.go .
RUN CGO_ENABLED=0 go build -o /mock main.go
FROM scratch
COPY --from=build /mock /mock
ENTRYPOINT ["/mock"]

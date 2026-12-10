FROM debian:bookworm-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends g++ pkg-config libcpp-httplib-dev libcurl4-openssl-dev nlohmann-json3-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY src .
RUN g++ -std=c++17 -O2 -Wall -Wextra -pthread main.cpp -o /ring-cache $(pkg-config --cflags --libs cpp-httplib) -lcurl

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends libcpp-httplib0.11 libcurl4 curl tini && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /ring-cache .
COPY web web
USER 65534:65534
ENTRYPOINT ["/usr/bin/tini", "--", "/app/ring-cache"]
CMD ["local"]

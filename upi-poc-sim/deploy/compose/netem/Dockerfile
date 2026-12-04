FROM alpine:3.21
RUN apk add --no-cache iproute2 iptables
COPY apply-netem.sh /usr/local/bin/apply-netem.sh
RUN chmod +x /usr/local/bin/apply-netem.sh
ENTRYPOINT ["/usr/local/bin/apply-netem.sh"]

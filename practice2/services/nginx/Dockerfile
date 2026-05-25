FROM nginx:1.25-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
RUN rm -f /etc/nginx/conf.d/default.conf.bak
EXPOSE 80 443

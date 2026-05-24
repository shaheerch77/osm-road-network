# =============================================================================
# Kepler.gl Web App Container
# Serves the static Kepler.gl HTML app via nginx
# =============================================================================
FROM nginx:1.27-alpine

# Copy nginx config
COPY nginx.conf /etc/nginx/conf.d/default.conf

# Copy static app
COPY app/kepler_app.html /usr/share/nginx/html/app.html

# Create index that redirects to app.html
RUN echo '<html><head><meta http-equiv="refresh" content="0;url=/app.html"/></head></html>' \
    > /usr/share/nginx/html/index.html

# Data directory (mounted as volume at runtime)
RUN mkdir -p /usr/share/nginx/html/data

EXPOSE 80

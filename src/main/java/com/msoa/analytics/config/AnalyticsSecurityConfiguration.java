package com.msoa.analytics.config;

import java.util.*;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.context.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.oauth2.core.*;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.web.SecurityFilterChain;

@Configuration(proxyBeanMethods=false) @ConditionalOnWebApplication
public class AnalyticsSecurityConfiguration {
    @Bean @Profile("mysql")
    public JwtDecoder analyticsJwtDecoder(@Value("${analytics.security.jwt-secret-base64}")String encoded){
        byte[] key;
        try{key=Base64.getDecoder().decode(encoded);}catch(IllegalArgumentException e){throw new IllegalStateException("Analytics JWT key must be standard Base64");}
        if(key.length<32)throw new IllegalStateException("Analytics HS256 key must contain at least 32 bytes");
        var decoder=NimbusJwtDecoder.withSecretKey(new SecretKeySpec(key,"HmacSHA256")).macAlgorithm(MacAlgorithm.HS256).build();
        OAuth2TokenValidator<Jwt> required=jwt->jwt.getExpiresAt()!=null && jwt.getSubject()!=null && !jwt.getSubject().isBlank()
            ? OAuth2TokenValidatorResult.success() : OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token","exp and sub are required",null));
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(JwtValidators.createDefault(),required));
        return decoder;
    }
    @Bean @Profile("mysql")
    public SecurityFilterChain analyticsReportsSecurity(HttpSecurity http,@Value("${analytics.security.raw-reports-enabled:false}")boolean raw)throws Exception {
        var converter=new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(jwt->jwt.getClaims().get("role") instanceof String role && "ADMIN".equalsIgnoreCase(role)
            ? List.of(new SimpleGrantedAuthority("ROLE_ADMIN")) : List.of());
        http.csrf(c->c.disable()).sessionManagement(s->s.sessionCreationPolicy(SessionCreationPolicy.STATELESS));
        http.authorizeHttpRequests(a->{
            a.dispatcherTypeMatchers(jakarta.servlet.DispatcherType.ERROR).permitAll();
            a.requestMatchers("/analytics/health","/analytics/status").permitAll();
            if(!raw)a.requestMatchers("/analytics/invalid-events").denyAll();
            a.requestMatchers(org.springframework.http.HttpMethod.GET,"/analytics/**").hasRole("ADMIN").anyRequest().denyAll();
        }).oauth2ResourceServer(o->o.jwt(j->j.jwtAuthenticationConverter(converter)));
        return http.build();
    }
}

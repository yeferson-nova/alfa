# Solicitud a la DBA: vigilancia de las lecturas de Oracle de NIIF 17

Para: equipo DBA, por medio de Andrés Castañeda.
De: Desarrollo NIIF 17 (Yeferson Nova).

## Contexto

Los jobs de extracción de NIIF 17 (Emisiones y Primas Cedidas) vigilan sus propias sesiones de lectura en Oracle. Cada sesión queda identificada en `V$SESSION.PROGRAM` con una marca que empieza por `NIIF`. Con esa vigilancia distinguimos una lectura que sigue trabajando de una que se quedó trabada. Si está trabada, el job la cancela, verifica que Oracle cerró la sesión y solo después la vuelve a lanzar, sin abrir sesiones de más.

Hoy el job ya tiene `SELECT` sobre `V_$SESSION`, `V_$SQL` y `V_$SESSION_LONGOPS`: en DEV y QA desde el 2026-12-29 y en PRD desde el 2026-12-23. Para saber si Oracle sigue trabajando aunque todavía no mande filas, necesitamos además los contadores por sesión: lecturas lógicas, lecturas físicas y bytes enviados al cliente.

## 1. Permisos

Es solo lectura de vistas de rendimiento. No se pide `ALTER SYSTEM` ni ningún otro privilegio de administración.

Se ejecuta en: Oracle ACSSOP (DEV y QA).

```sql
GRANT SELECT ON SYS.V_$SESSTAT TO DATALAKE_ACSELE_SOP;
GRANT SELECT ON SYS.V_$STATNAME TO DATALAKE_ACSELE_SOP;
```

Se ejecuta en: Oracle de producción.

```sql
GRANT SELECT ON SYS.V_$SESSTAT TO DATALAKE_ACSELE_PRD;
GRANT SELECT ON SYS.V_$STATNAME TO DATALAKE_ACSELE_PRD;
```

Comprobación, que se ejecuta en Oracle en cada base:

```sql
SELECT GRANTEE, TABLE_NAME, PRIVILEGE
  FROM DBA_TAB_PRIVS
 WHERE GRANTEE IN ('DATALAKE_ACSELE_SOP', 'DATALAKE_ACSELE_PRD')
   AND TABLE_NAME IN ('V_$SESSION', 'V_$SQL', 'V_$SESSION_LONGOPS', 'V_$SESSTAT', 'V_$STATNAME')
 ORDER BY GRANTEE, TABLE_NAME;
```

## 2. Preguntas

1. ¿Está activo `SQLNET.EXPIRE_TIME` en el `sqlnet.ora` del servidor de ACSSOP y en el de producción? ¿Con qué valor?
2. Se nos informó que las sesiones de más de 2 horas se cierran. ¿Aplica a los usuarios `DATALAKE_ACSELE_SOP` y `DATALAKE_ACSELE_PRD`? ¿Con qué criterio (tiempo conectada, tiempo activa, horario) y de qué forma (`KILL SESSION` o `KILL SESSION ... IMMEDIATE`)?
3. Para una prueba controlada en QA: ¿pueden cerrar una sesión nuestra (marca `NIIF` en `PROGRAM`) durante una ejecución acordada? Así comprobamos que el job la detecta, verifica el cierre y relanza sin dejar sesiones abiertas.

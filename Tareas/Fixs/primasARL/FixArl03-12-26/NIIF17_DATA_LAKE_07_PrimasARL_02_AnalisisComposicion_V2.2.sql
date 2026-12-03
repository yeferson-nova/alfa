with prep_primas_arl_etp_1_1 as (
	select /*+ parallel(4) */
		  parndss.nid_endoso				as parndss_nid_endoso				-- nid_endoso
		, parndss.cod_sucursal_alfa			as parndss_cod_sucursal_alfa		-- cod_sucursal_alfa
		, parndss.nid_poliza				as parndss_nid_poliza				-- nid_poliza
		, parndss.modulo					as parndss_modulo					-- modulo
		, parndss.fec_expedicion			as parndss_fec_expedicion			-- fec_expedicion
		, parndss.vlr_asegurado				as parndss_vlr_asegurado
		, parndss.hora_desde				as parndss_hora_desde
		, parndss.hora_hasta				as parndss_hora_hasta
		, parndss.fec_inicial				as parndss_fec_inicial
		, parndss.fec_final					as parndss_fec_final
		, parndss.periodo					as parndss_periodo					-- per_expedicion
		, parndss.vlr_prima					as parndss_vlr_prima				-- vlr_prima
		, parndss.vlr_gastos				as parndss_vlr_gastos
		, parndss.vlr_iva					as parndss_vlr_iva
		, parndss.pcj_iva					as parndss_pcj_iva
		, parndss.pcj_gastos				as parndss_pcj_gastos
		, parndss.vlr_total					as parndss_vlr_total
		, parndss.objeto					as parndss_objeto
		, parndss.fec_envio_point			as parndss_fec_envio_point
		, parndss.fec_proceso_point			as parndss_fec_proceso_point		-- fec_proceso_point
		, parndss.bln_proceso				as parndss_bln_proceso
		, parndss.cod_tipo_endoso			as parndss_cod_tipo_endoso			-- cod_tipo_endoso
		, parndss.cod_razon_modificacion	as parndss_cod_razon_modificacion
		, parndss.num_endoso_point			as parndss_num_endoso_point
		, parndss.periodo_point				as parndss_periodo_point			-- per_proceso_point
		, parndss.cod_tipo_operacion		as parndss_cod_tipo_operacion
		, parndss.nid_endoso_reversion		as parndss_nid_endoso_reversion
		, parndss.nid_endoso_reversado		as parndss_nid_endoso_reversado
		, parndss.vlr_total_recaudo			as parndss_vlr_total_recaudo
		, parndss.bln_procesado_recaudo		as parndss_bln_procesado_recaudo
		, parndss.cod_tipo_endoso_arp		as parndss_cod_tipo_endoso_arp		-- cod_tipo_endoso_arp
		, parndss.vlr_total_recaudo_point	as parndss_vlr_total_recaudo_point
	from arpprod.par_endosos parndss
	where parndss.fec_proceso_point between to_date('01/12/2025 00:00:00','dd/mm/yyyy hh24:mi:ss') and to_date('31/12/2025 23:59:59','dd/mm/yyyy hh24:mi:ss')
), prep_primas_arl_etp_1_2 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_endoso				-- nid_endoso
		, parndss.parndss_cod_sucursal_alfa			-- cod_sucursal_alfa
		, parndss.parndss_nid_poliza				-- nid_poliza
		, parndss.parndss_modulo					-- modulo
		, parndss.parndss_fec_expedicion			-- fec_expedicion
		, parndss.parndss_vlr_asegurado
		, parndss.parndss_hora_desde
		, parndss.parndss_hora_hasta
		, parndss.parndss_fec_inicial
		, parndss.parndss_fec_final
		, parndss.parndss_periodo					-- per_expedicion
		, parndss.parndss_vlr_prima					-- vlr_prima
		, parndss.parndss_vlr_gastos
		, parndss.parndss_vlr_iva
		, parndss.parndss_pcj_iva
		, parndss.parndss_pcj_gastos
		, parndss.parndss_vlr_total
		, parndss.parndss_objeto
		, parndss.parndss_fec_envio_point
		, parndss.parndss_fec_proceso_point			-- fec_proceso_point
		, parndss.parndss_bln_proceso
		, parndss.parndss_cod_tipo_endoso			-- cod_tipo_endoso
		, parndss.parndss_cod_razon_modificacion
		, parndss.parndss_num_endoso_point
		, parndss.parndss_periodo_point				-- per_proceso_point
		, parndss.parndss_cod_tipo_operacion
		, parndss.parndss_nid_endoso_reversion
		, parndss.parndss_nid_endoso_reversado
		, parndss.parndss_vlr_total_recaudo
		, parndss.parndss_bln_procesado_recaudo
		, parndss.parndss_cod_tipo_endoso_arp		-- cod_tipo_endoso_arp
		, parndss.parndss_vlr_total_recaudo_point
		, cgrtpsndss.cod_tipo_endoso			as cgrtpsndss_cod_tipo_endoso
		, cgrtpsndss.nombre_tipo				as cgrtpsndss_nombre_tipo
		, cgrtpsndss.cod_transaccion_point		as cgrtpsndss_cod_transaccion_point
		, gartpsndssarp.cod_tipo_endoso_arp		as gartpsndssarp_cod_tipo_endoso_arp
		, gartpsndssarp.descripcion				as gartpsndssarp_descripcion
		, gartpsndssarp.abreviatura				as gartpsndssarp_abreviatura
		, parplzs.cod_sucursal_alfa				as parplzs_cod_sucursal_alfa
		, parplzs.nid_poliza					as parplzs_nid_poliza
		, parplzs.modulo						as parplzs_modulo
		, parplzs.cod_poliza_point				as parplzs_cod_poliza_point
		, parplzs.num_endoso					as parplzs_num_endoso
		, parplzs.fec_expedicion				as parplzs_fec_expedicion
		, parplzs.hora_desde					as parplzs_hora_desde
		, parplzs.hora_hasta					as parplzs_hora_hasta
		, parplzs.cod_ramo						as parplzs_cod_ramo
		, parplzs.cod_coaseguro					as parplzs_cod_coaseguro
		, parplzs.cod_departamento				as parplzs_cod_departamento
		, parplzs.cod_ciudad					as parplzs_cod_ciudad
		, parplzs.cod_agente					as parplzs_cod_agente
		, parplzs.fec_inicial_vigencia			as parplzs_fec_inicial_vigencia
		, parplzs.fec_final_vigencia			as parplzs_fec_final_vigencia
		, parplzs.fec_ingreso_point				as parplzs_fec_ingreso_point
		, parplzs.periodo_activo				as parplzs_periodo_activo
		, parplzs.bln_vigente					as parplzs_bln_vigente
		, parplzs.cod_producto					as parplzs_cod_producto
		, cgrscrslslf.cod_sucursal_alfa			as cgrscrslslf_cod_sucursal_alfa
		, cgrscrslslf.cod_estado				as cgrscrslslf_cod_estado
		, cgrscrslslf.nombre					as cgrscrslslf_nombre					-- nom_sucursal_alfa
		, cgrscrslslf.cod_sucursal_vida			as cgrscrslslf_cod_sucursal_vida
		, cgrscrslslf.cod_agrupadora			as cgrscrslslf_cod_agrupadora
		, cgrscrslslf.cod_departamento			as cgrscrslslf_cod_departamento
		, cgrscrslslf.cod_ciudad				as cgrscrslslf_cod_ciudad
		, cgrscrslslf.cod_compania				as cgrscrslslf_cod_compania
		, cgrscrslslf.direccion					as cgrscrslslf_direccion
		, cgrscrslslf.telefono					as cgrscrslslf_telefono
		, parflcns.nid_afiliacion				as parflcns_nid_afiliacion				-- nid_afiliacion
		, parflcns.nid_afiliacion_potencial		as parflcns_nid_afiliacion_potencial
		, parflcns.cod_tipo_identificacion		as parflcns_cod_tipo_identificacion
		, parflcns.nid_numero_identificacion	as parflcns_nid_numero_identificacion
		, parflcns.nid_consecutivo				as parflcns_nid_consecutivo
		, parflcns.fec_inicio_vigencia			as parflcns_fec_inicio_vigencia
		, parflcns.fec_radicacion				as parflcns_fec_radicacion
		, parflcns.periodo_ultima_proyeccion	as parflcns_periodo_ultima_proyeccion
		, parflcns.periodo_ultimo_pago			as parflcns_periodo_ultimo_pago
		, parflcns.fec_registro					as parflcns_fec_registro
		, parflcns.cod_estado					as parflcns_cod_estado
		, parflcns.cod_procesamiento_autoliq	as parflcns_cod_procesamiento_autoliq
		, parflcns.cod_forma_pago				as parflcns_cod_forma_pago
		, parflcns.cod_excepcion				as parflcns_cod_excepcion
		, parflcns.cod_sucursal_alfa			as parflcns_cod_sucursal_alfa
		, parflcns.bln_intermediario			as parflcns_bln_intermediario
		, parflcns.num_sucursales				as parflcns_num_sucursales
		, parflcns.num_centros_trabajo			as parflcns_num_centros_trabajo
		, parflcns.cod_clase_afiliacion			as parflcns_cod_clase_afiliacion
		, parflcns.cod_arp_anterior				as parflcns_cod_arp_anterior
		, parflcns.bln_extemporanea				as parflcns_bln_extemporanea
		, parflcns.bln_acuerdo_pago				as parflcns_bln_acuerdo_pago
		, parflcns.bln_pyme						as parflcns_bln_pyme
		, parflcns.fec_fin_vigencia				as parflcns_fec_fin_vigencia
		, parflcns.pcj_maximo_intermediacion	as parflcns_pcj_maximo_intermediacion
		, parflcns.bln_contratante				as parflcns_bln_contratante
		, parflcns.num_formulario				as parflcns_num_formulario
		, parflcns.cod_tipo_aportante			as parflcns_cod_tipo_aportante
		, parflcns.cod_tipo_vinculador_laboral	as parflcns_cod_tipo_vinculador_laboral
		, parflcns.usuario_registro				as parflcns_usuario_registro
		, parflcns.usuario_modificacion			as parflcns_usuario_modificacion
		, parflcns.fec_modificacion				as parflcns_fec_modificacion
		, parflcns.usuario_encargado			as parflcns_usuario_encargado
		, parflcns.fec_asigna_encargado			as parflcns_fec_asigna_encargado
		, parflcns.bln_olcsa					as parflcns_bln_olcsa
		, parflcns.bln_empresa_especial			as parflcns_bln_empresa_especial
		, parflcns.cod_tipo_cliente				as parflcns_cod_tipo_cliente
		, parflcns.cod_tipo_desafiliacion		as parflcns_cod_tipo_desafiliacion
		, parflcns.cod_clase_aportante			as parflcns_cod_clase_aportante
		, parflcns.cod_tipo_carnet				as parflcns_cod_tipo_carnet
		, parflcns.bln_actualiza_tipo_carne		as parflcns_bln_actualiza_tipo_carne
		, parflcns.nid_intermediario			as parflcns_nid_intermediario
		, parflcns.nid_canal					as parflcns_nid_canal
		, parflcns.pcj_intermediacion			as parflcns_pcj_intermediacion
		, parflcns.estado_sincronizacion		as parflcns_estado_sincronizacion
		, parflcns.sede_principal				as parflcns_sede_principal
		, parflcns.zona							as parflcns_zona
	from prep_primas_arl_etp_1_1 parndss
	inner join general.cgr_tipos_endosos cgrtpsndss
	on parndss.parndss_cod_tipo_endoso = cgrtpsndss.cod_tipo_endoso -- Segmentar las consultas venideras para optimizar los tiempos
	inner join arpprod.gar_tipos_endosos_arp gartpsndssarp
	on parndss.parndss_cod_tipo_endoso_arp = gartpsndssarp.cod_tipo_endoso_arp
	inner join arpprod.par_polizas parplzs
	on 	parndss.parndss_cod_sucursal_alfa	= parplzs.cod_sucursal_alfa
	and parndss.parndss_nid_poliza 			= parplzs.nid_poliza
	and parndss.parndss_modulo 				= parplzs.modulo
	inner join general.cgr_sucursales_alfa cgrscrslslf
	on parndss.parndss_cod_sucursal_alfa = cgrscrslslf.cod_sucursal_alfa
	inner join arpprod.par_afiliaciones parflcns
	on parndss.parndss_nid_poliza = parflcns.nid_afiliacion
), prep_primas_arl_etp_1_3 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_endoso				-- nid_endoso
		, parndss.parndss_cod_sucursal_alfa			-- cod_sucursal_alfa
		, parndss.parndss_nid_poliza				-- nid_poliza
		, parndss.parndss_modulo					-- modulo
		, parndss.parndss_fec_expedicion			-- fec_expedicion
		, parndss.parndss_vlr_asegurado
		, parndss.parndss_hora_desde
		, parndss.parndss_hora_hasta
		, parndss.parndss_fec_inicial
		, parndss.parndss_fec_final
		, parndss.parndss_periodo					-- per_expedicion
		, parndss.parndss_vlr_prima					-- vlr_prima
		, parndss.parndss_vlr_gastos
		, parndss.parndss_vlr_iva
		, parndss.parndss_pcj_iva
		, parndss.parndss_pcj_gastos
		, parndss.parndss_vlr_total
		, parndss.parndss_objeto
		, parndss.parndss_fec_envio_point
		, parndss.parndss_fec_proceso_point			-- fec_proceso_point
		, parndss.parndss_bln_proceso
		, parndss.parndss_cod_tipo_endoso			-- cod_tipo_endoso
		, parndss.parndss_cod_razon_modificacion
		, parndss.parndss_num_endoso_point
		, parndss.parndss_periodo_point				-- per_proceso_point
		, parndss.parndss_cod_tipo_operacion
		, parndss.parndss_nid_endoso_reversion
		, parndss.parndss_nid_endoso_reversado
		, parndss.parndss_vlr_total_recaudo
		, parndss.parndss_bln_procesado_recaudo
		, parndss.parndss_cod_tipo_endoso_arp		-- cod_tipo_endoso_arp
		, parndss.parndss_vlr_total_recaudo_point
		, parndss.cgrtpsndss_cod_tipo_endoso
		, parndss.cgrtpsndss_nombre_tipo
		, parndss.cgrtpsndss_cod_transaccion_point
		, parndss.gartpsndssarp_cod_tipo_endoso_arp
		, parndss.gartpsndssarp_descripcion
		, parndss.gartpsndssarp_abreviatura
		, parndss.parplzs_cod_sucursal_alfa
		, parndss.parplzs_nid_poliza
		, parndss.parplzs_modulo
		, parndss.parplzs_cod_poliza_point
		, parndss.parplzs_num_endoso
		, parndss.parplzs_fec_expedicion
		, parndss.parplzs_hora_desde
		, parndss.parplzs_hora_hasta
		, parndss.parplzs_cod_ramo
		, parndss.parplzs_cod_coaseguro
		, parndss.parplzs_cod_departamento
		, parndss.parplzs_cod_ciudad
		, parndss.parplzs_cod_agente
		, parndss.parplzs_fec_inicial_vigencia
		, parndss.parplzs_fec_final_vigencia
		, parndss.parplzs_fec_ingreso_point
		, parndss.parplzs_periodo_activo
		, parndss.parplzs_bln_vigente
		, parndss.parplzs_cod_producto
		, parndss.cgrscrslslf_cod_sucursal_alfa
		, parndss.cgrscrslslf_cod_estado
		, parndss.cgrscrslslf_nombre					-- nom_sucursal_alfa
		, parndss.cgrscrslslf_cod_sucursal_vida
		, parndss.cgrscrslslf_cod_agrupadora
		, parndss.cgrscrslslf_cod_departamento
		, parndss.cgrscrslslf_cod_ciudad
		, parndss.cgrscrslslf_cod_compania
		, parndss.cgrscrslslf_direccion
		, parndss.cgrscrslslf_telefono
		, parndss.parflcns_nid_afiliacion				-- nid_afiliacion
		, parndss.parflcns_nid_afiliacion_potencial
		, parndss.parflcns_cod_tipo_identificacion		-- cod_tipo_identificacion_tercero
		, parndss.parflcns_nid_numero_identificacion	-- nid_numero_identificacion_tercero
		, parndss.parflcns_nid_consecutivo
		, parndss.parflcns_fec_inicio_vigencia
		, parndss.parflcns_fec_radicacion
		, parndss.parflcns_periodo_ultima_proyeccion
		, parndss.parflcns_periodo_ultimo_pago
		, parndss.parflcns_fec_registro
		, parndss.parflcns_cod_estado
		, parndss.parflcns_cod_procesamiento_autoliq
		, parndss.parflcns_cod_forma_pago
		, parndss.parflcns_cod_excepcion
		, parndss.parflcns_cod_sucursal_alfa
		, parndss.parflcns_bln_intermediario
		, parndss.parflcns_num_sucursales
		, parndss.parflcns_num_centros_trabajo
		, parndss.parflcns_cod_clase_afiliacion
		, parndss.parflcns_cod_arp_anterior
		, parndss.parflcns_bln_extemporanea
		, parndss.parflcns_bln_acuerdo_pago
		, parndss.parflcns_bln_pyme
		, parndss.parflcns_fec_fin_vigencia
		, parndss.parflcns_pcj_maximo_intermediacion
		, parndss.parflcns_bln_contratante
		, parndss.parflcns_num_formulario
		, parndss.parflcns_cod_tipo_aportante
		, parndss.parflcns_cod_tipo_vinculador_laboral
		, parndss.parflcns_usuario_registro
		, parndss.parflcns_usuario_modificacion
		, parndss.parflcns_fec_modificacion
		, parndss.parflcns_usuario_encargado
		, parndss.parflcns_fec_asigna_encargado
		, parndss.parflcns_bln_olcsa
		, parndss.parflcns_bln_empresa_especial
		, parndss.parflcns_cod_tipo_cliente
		, parndss.parflcns_cod_tipo_desafiliacion
		, parndss.parflcns_cod_clase_aportante
		, parndss.parflcns_cod_tipo_carnet
		, parndss.parflcns_bln_actualiza_tipo_carne
		, parndss.parflcns_nid_intermediario
		, parndss.parflcns_nid_canal
		, parndss.parflcns_pcj_intermediacion
		, parndss.parflcns_estado_sincronizacion
		, parndss.parflcns_sede_principal
		, parndss.parflcns_zona
		, acuprsnsjrdcs.cod_tipo_identificacion			as acuprsnsjrdcs_cod_tipo_identificacion
		, acuprsnsjrdcs.nid_numero_identificacion		as acuprsnsjrdcs_nid_numero_identificacion
		, acuprsnsjrdcs.nid_consecutivo					as acuprsnsjrdcs_nid_consecutivo
		, acuprsnsjrdcs.fec_constitucion				as acuprsnsjrdcs_fec_constitucion
		, acuprsnsjrdcs.pin_point						as acuprsnsjrdcs_pin_point
		, acuprsnsjrdcs.fec_registro					as acuprsnsjrdcs_fec_registro
		, acuprsnsjrdcs.cod_regimen						as acuprsnsjrdcs_cod_regimen
		, acuprsnsjrdcs.cod_actividad_economica_ica		as acuprsnsjrdcs_cod_actividad_economica_ica
		, acuprsnsjrdcs.cod_actividad_economica_dian	as acuprsnsjrdcs_cod_actividad_economica_dian
		, acuprsnsjrdcs.sigla							as acuprsnsjrdcs_sigla
		, acuprsnsjrdcs.cod_actividad_economica_sgss	as acuprsnsjrdcs_cod_actividad_economica_sgss
		, acuprsnsjrdcs.cod_actividad_economica_ciiu	as acuprsnsjrdcs_cod_actividad_economica_ciiu
		, acuprsnsjrdcs.nombre_comercial				as acuprsnsjrdcs_nombre_comercial
		, acuprsnsjrdcs.cod_grupo_empresarial			as acuprsnsjrdcs_cod_grupo_empresarial
		, acuprsnsjrdcs.digito_verificacion				as acuprsnsjrdcs_digito_verificacion
		, acuprsnsjrdcs.razon_social					as acuprsnsjrdcs_razon_social
		, acuprsnsjrdcs.cod_estado						as acuprsnsjrdcs_cod_estado
		, acuprsnsjrdcs.cod_departamento				as acuprsnsjrdcs_cod_departamento
		, acuprsnsjrdcs.cod_ciudad						as acuprsnsjrdcs_cod_ciudad
		, acuprsnsjrdcs.cod_sector_empresarial			as acuprsnsjrdcs_cod_sector_empresarial
		, acuprsnsjrdcs.cod_naturaleza_empresa			as acuprsnsjrdcs_cod_naturaleza_empresa
		, acuprsnsjrdcs.cod_tipo_empresa				as acuprsnsjrdcs_cod_tipo_empresa
		, acuprsnsjrdcs.cod_clase_sociedad				as acuprsnsjrdcs_cod_clase_sociedad
		, acuprsnsjrdcs.cod_tamano_empresa				as acuprsnsjrdcs_cod_tamano_empresa
		, acuprsnsjrdcs.cod_entidad_supervisora			as acuprsnsjrdcs_cod_entidad_supervisora
		, acuprsnsjrdcs.observaciones					as acuprsnsjrdcs_observaciones
		, acuprsnsjrdcs.representante_legal				as acuprsnsjrdcs_representante_legal
		, acuprsnsjrdcs.cod_tipo_identificacion_repleg	as acuprsnsjrdcs_cod_tipo_identificacion_repleg
		, acuprsnsjrdcs.nid_numero_identificacion_repl	as acuprsnsjrdcs_nid_numero_identificacion_repl
		, acuprsnsjrdcs.digito_verificacion_repleg		as acuprsnsjrdcs_digito_verificacion_repleg
		, acuprsnsjrdcs.fec_inicio_cese_actividad		as acuprsnsjrdcs_fec_inicio_cese_actividad
		, acuprsnsjrdcs.cod_tipo_cese_actividad			as acuprsnsjrdcs_cod_tipo_cese_actividad
		, acuprsnsjrdcs.fec_fin_actividad_comercial		as acuprsnsjrdcs_fec_fin_actividad_comercial
		, acuprsnsjrdcs.usuario_modificacion			as acuprsnsjrdcs_usuario_modificacion
		, acuprsnsjrdcs.fec_modificacion				as acuprsnsjrdcs_fec_modificacion
		, acuprsnsjrdcs.correo_representante_legal		as acuprsnsjrdcs_correo_representante_legal
		, acuprsnsjrdcs.cargo_representante_legal		as acuprsnsjrdcs_cargo_representante_legal
		, acuprsnsntrls.cod_tipo_identificacion			as acuprsnsntrls_cod_tipo_identificacion
		, acuprsnsntrls.nid_numero_identificacion		as acuprsnsntrls_nid_numero_identificacion
		, acuprsnsntrls.primer_apellido					as acuprsnsntrls_primer_apellido
		, acuprsnsntrls.segundo_apellido				as acuprsnsntrls_segundo_apellido
		, acuprsnsntrls.primer_nombre					as acuprsnsntrls_primer_nombre
		, acuprsnsntrls.segundo_nombre					as acuprsnsntrls_segundo_nombre
		, acuprsnsntrls.fec_nacimiento					as acuprsnsntrls_fec_nacimiento
		, acuprsnsntrls.genero							as acuprsnsntrls_genero
		, acuprsnsntrls.cod_estado_civil				as acuprsnsntrls_cod_estado_civil
		, acuprsnsntrls.pin_point						as acuprsnsntrls_pin_point
		, acuprsnsntrls.fec_muerte						as acuprsnsntrls_fec_muerte
		, acuprsnsntrls.fec_registro					as acuprsnsntrls_fec_registro
		, acuprsnsntrls.vlr_nivel_ingresos				as acuprsnsntrls_vlr_nivel_ingresos
		, acuprsnsntrls.cargo							as acuprsnsntrls_cargo
		, acuprsnsntrls.cod_ocupacion					as acuprsnsntrls_cod_ocupacion
		, acuprsnsntrls.cod_actividad_economica_ciiu	as acuprsnsntrls_cod_actividad_economica_ciiu
		, acuprsnsntrls.cod_departamento_nacimiento		as acuprsnsntrls_cod_departamento_nacimiento
		, acuprsnsntrls.cod_ciudad_nacimiento			as acuprsnsntrls_cod_ciudad_nacimiento
		, acuprsnsntrls.cod_tratamiento					as acuprsnsntrls_cod_tratamiento
		, acuprsnsntrls.cod_estado						as acuprsnsntrls_cod_estado
		, acuprsnsntrls.cod_tipo_sanguineo				as acuprsnsntrls_cod_tipo_sanguineo
		, acuprsnsntrls.cod_eps_ultima					as acuprsnsntrls_cod_eps_ultima
		, acuprsnsntrls.cod_nivel_educativo				as acuprsnsntrls_cod_nivel_educativo
		, acuprsnsntrls.cod_profesion					as acuprsnsntrls_cod_profesion
		, acuprsnsntrls.cod_entidad_educativa			as acuprsnsntrls_cod_entidad_educativa
		, acuprsnsntrls.cod_estado_salud				as acuprsnsntrls_cod_estado_salud
		, acuprsnsntrls.observaciones					as acuprsnsntrls_observaciones
		, acuprsnsntrls.cod_actividad_economica_sgss	as acuprsnsntrls_cod_actividad_economica_sgss
		, acuprsnsntrls.cod_afp_ultima					as acuprsnsntrls_cod_afp_ultima
		, acuprsnsntrls.fec_modificacion_muerte			as acuprsnsntrls_fec_modificacion_muerte
		, acuprsnsntrls.nid_nuip						as acuprsnsntrls_nid_nuip
		, acuprsnsntrls.usuario_creacion				as acuprsnsntrls_usuario_creacion
		, acuprsnsntrls.usuario_modificacion			as acuprsnsntrls_usuario_modificacion
		, acuprsnsntrls.fec_modificacion				as acuprsnsntrls_fec_modificacion
		, acuprsnsntrls.cod_ocupacion_ciuo_88			as acuprsnsntrls_cod_ocupacion_ciuo_88
		, acuprsnsntrls.cod_arp							as acuprsnsntrls_cod_arp
		, acuprsnsntrls.fec_expedicion_documento		as acuprsnsntrls_fec_expedicion_documento
		, acuprsnsntrls.cod_ciudad_expedicion_docu		as acuprsnsntrls_cod_ciudad_expedicion_docu
		, acuprsnsntrls.cod_departamento_expe_docu		as acuprsnsntrls_cod_departamento_expe_docu
		, acuprsnsntrls.bln_residente_exterior			as acuprsnsntrls_bln_residente_exterior
		, acuprsnsntrls.fec_ingreso_afp					as acuprsnsntrls_fec_ingreso_afp
		, acuprsnsntrls.condicion_invalidez				as acuprsnsntrls_condicion_invalidez
		, acuprsnsntrls.nacionalidad					as acuprsnsntrls_nacionalidad
		, acuprsnsntrls.num_cuenta_afp					as acuprsnsntrls_num_cuenta_afp
		, acuprsnsntrls.vlr_salario_base_afp			as acuprsnsntrls_vlr_salario_base_afp
		, acuprsnsntrls.ult_periodo_cot_afp				as acuprsnsntrls_ult_periodo_cot_afp
		, acuprsnsntrls.cod_coment_fec_muerte			as acuprsnsntrls_cod_coment_fec_muerte
		, acuprsnsntrls.origen_cambio					as acuprsnsntrls_origen_cambio
	from prep_primas_arl_etp_1_2 parndss
	left join general.acu_personas_juridicas acuprsnsjrdcs
	on	parndss.parflcns_cod_tipo_identificacion	= acuprsnsjrdcs.cod_tipo_identificacion
	and	parndss.parflcns_nid_numero_identificacion	= acuprsnsjrdcs.nid_numero_identificacion
	left join general.acu_personas_naturales acuprsnsntrls
	on 	parndss.parflcns_cod_tipo_identificacion	= acuprsnsntrls.cod_tipo_identificacion
	and parndss.parflcns_nid_numero_identificacion	= acuprsnsntrls.nid_numero_identificacion
), prep_primas_arl_etp_1_4 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza						-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso						-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima							-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion					-- fec_expedicion						atributo salida
		, parndss.parndss_periodo							-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point					-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point						-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso					-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp				-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo							-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa					-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre						-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion					-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion			-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion		-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion	--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial			-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social				-- 										atributo insumo
		, parndss.acuprsnsntrls_cod_tipo_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion	--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido			-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre				-- 										atributo insumo
	from prep_primas_arl_etp_1_3 parndss
), prep_primas_arl_etp_2_val_1 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza											-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso											-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima												-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion										-- fec_expedicion						atributo salida
		, parndss.parndss_periodo												-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point										-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point											-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso										-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp									-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo												-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa										-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre											-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion										-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion								-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion							-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion							--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion						--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial								-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsjrdcs_nombre_comercial, '(^\s)') then 1
				else 0
			end) as acuprsnsjrdcs_nombre_comercial_val_1						--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social									-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsjrdcs_razon_social, '(^\s)') then 1
				else 0
			end) as acuprsnsjrdcs_razon_social_val_1							--										atributo validatorio
		, parndss.acuprsnsntrls_cod_tipo_identificacion							--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion						--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido									-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsntrls_primer_apellido, '(^\s)') then 1
				else 0
			end) as acuprsnsntrls_primer_apellido_val_1							--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido								-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsntrls_segundo_apellido, '(^\s)') then 1
				else 0
			end) as acuprsnsntrls_segundo_apellido_val_1						--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre									-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsntrls_primer_nombre, '(^\s)') then 1
				else 0
			end) as acuprsnsntrls_primer_nombre_val_1							--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre									-- 										atributo insumo
		, (case
				when regexp_like(parndss.acuprsnsntrls_segundo_nombre, '(^\s)') then 1
				else 0
			end) as acuprsnsntrls_segundo_nombre_val_1							--										atributo validatorio
	from prep_primas_arl_etp_1_4 parndss
), prep_primas_arl_etp_3_rem_1 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, (case
				when parndss.acuprsnsjrdcs_nombre_comercial_val_1 = 1 then ltrim(parndss.acuprsnsjrdcs_nombre_comercial)
				else null
			end) as acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, (case
				when parndss.acuprsnsjrdcs_razon_social_val_1 = 1 then ltrim(parndss.acuprsnsjrdcs_razon_social)
				else null
			end) as acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_primer_apellido_val_1 = 1 then ltrim(parndss.acuprsnsntrls_primer_apellido)
				else null
			end) as acuprsnsntrls_primer_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_segundo_apellido_val_1 = 1 then ltrim(parndss.acuprsnsntrls_segundo_apellido)
				else null
			end) as acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_primer_nombre_val_1 = 1 then ltrim(parndss.acuprsnsntrls_primer_nombre)
				else null
			end) as acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_segundo_nombre_val_1 = 1 then ltrim(parndss.acuprsnsntrls_segundo_nombre)
				else null
			end) as acuprsnsntrls_segundo_nombre_val_1_rem_1	--										atributo remediado
	from prep_primas_arl_etp_2_val_1 parndss
), prep_primas_arl_etp_2_val_2 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsjrdcs_nombre_comercial_val_2		--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsjrdcs_razon_social_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsjrdcs_razon_social_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_1_rem_1		--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsntrls_primer_apellido_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsntrls_primer_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsntrls_segundo_apellido_val_2		--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsntrls_primer_nombre_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsntrls_primer_nombre_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1		--										atributo remediado
		, (case
				when regexp_like(parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1, '(\s$)') then 1
				else 0
			end) as acuprsnsntrls_segundo_nombre_val_2			--										atributo validatorio
	from prep_primas_arl_etp_3_rem_1 parndss
), prep_primas_arl_etp_3_rem_2 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2			--										atributo validatorio
		, (case
				when parndss.acuprsnsjrdcs_nombre_comercial_val_2 = 1 then ltrim(parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1)
				else null
			end) as acuprsnsjrdcs_nombre_comercial_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_val_2				--										atributo validatorio
		, (case
				when parndss.acuprsnsjrdcs_razon_social_val_2 = 1 then ltrim(parndss.acuprsnsjrdcs_razon_social_val_1_rem_1)
				else null
			end) as acuprsnsjrdcs_razon_social_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_val_2			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_primer_apellido_val_2 = 1 then ltrim(parndss.acuprsnsntrls_primer_apellido_val_1_rem_1)
				else null
			end) as acuprsnsntrls_primer_apellido_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_val_2			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_segundo_apellido_val_2 = 1 then ltrim(parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1)
				else null
			end) as acuprsnsntrls_segundo_apellido_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_val_2				--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_primer_nombre_val_2 = 1 then ltrim(parndss.acuprsnsntrls_primer_nombre_val_1_rem_1)
				else null
			end) as acuprsnsntrls_primer_nombre_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_val_2			--										atributo validatorio
		, (case
				when parndss.acuprsnsntrls_segundo_nombre_val_2 = 1 then ltrim(parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1)
				else null
			end) as acuprsnsntrls_segundo_nombre_val_2_rem_2	--										atributo remediado
	from prep_primas_arl_etp_2_val_2 parndss
), prep_primas_arl_etp_4_dcs_1 as (
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2_rem_2	--										atributo remediado
		, (case
				when acuprsnsjrdcs_nombre_comercial_val_2 = 1 then acuprsnsjrdcs_nombre_comercial_val_2_rem_2
				when acuprsnsjrdcs_nombre_comercial_val_1 = 1 then acuprsnsjrdcs_nombre_comercial_val_1_rem_1
				else acuprsnsjrdcs_nombre_comercial
			end) as acuprsnsjrdcs_nombre_comercial_dec			--										atributo decision
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_val_2				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_2_rem_2		--										atributo remediado
		, (case
				when acuprsnsjrdcs_razon_social_val_2 = 1 then acuprsnsjrdcs_razon_social_val_2_rem_2
				when acuprsnsjrdcs_razon_social_val_1 = 1 then acuprsnsjrdcs_razon_social_val_1_rem_1
				else acuprsnsjrdcs_razon_social
			end) as acuprsnsjrdcs_razon_social_dec				--										atributo decision
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_2_rem_2		--										atributo remediado
		, (case
				when acuprsnsntrls_primer_apellido_val_2 = 1 then acuprsnsntrls_primer_apellido_val_2_rem_2
				when acuprsnsntrls_primer_apellido_val_1 = 1 then acuprsnsntrls_primer_apellido_val_1_rem_1
				else acuprsnsntrls_primer_apellido
			end) as acuprsnsntrls_primer_apellido_dec			--										atributo decision
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_2_rem_2	--										atributo remediado
		, (case
				when acuprsnsntrls_segundo_apellido_val_2 = 1 then acuprsnsntrls_segundo_apellido_val_2_rem_2
				when acuprsnsntrls_segundo_apellido_val_1 = 1 then acuprsnsntrls_segundo_apellido_val_1_rem_1
				else acuprsnsntrls_segundo_apellido
			end) as acuprsnsntrls_segundo_apellido_dec			--										atributo decision
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_val_2				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_2_rem_2		--										atributo remediado
		, (case
				when acuprsnsntrls_primer_nombre_val_2 = 1 then acuprsnsntrls_primer_nombre_val_2_rem_2
				when acuprsnsntrls_primer_nombre_val_1 = 1 then acuprsnsntrls_primer_nombre_val_1_rem_1
				else acuprsnsntrls_primer_nombre
			end) as acuprsnsntrls_primer_nombre_dec				--										atributo decision
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_2_rem_2		--										atributo remediado
		, (case
				when acuprsnsntrls_segundo_nombre_val_2 = 1 then acuprsnsntrls_segundo_nombre_val_2_rem_2
				when acuprsnsntrls_segundo_nombre_val_1 = 1 then acuprsnsntrls_segundo_nombre_val_1_rem_1
				else acuprsnsntrls_segundo_nombre
			end) as acuprsnsntrls_segundo_nombre_dec			--										atributo decision
	from prep_primas_arl_etp_3_rem_2 parndss
), prep_primas_arl_etp_4_dcs_2 as (	
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_dec			--										atributo decision
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_val_2				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_dec				--										atributo decision
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_dec				--										atributo decision
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_dec			--										atributo decision
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_val_2				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_dec				--										atributo decision
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_dec				--										atributo decision
		, substr((parndss.acuprsnsntrls_primer_apellido_dec || parndss.acuprsnsntrls_segundo_apellido_dec || parndss.acuprsnsntrls_primer_nombre_dec || parndss.acuprsnsntrls_segundo_nombre_dec), 0, 30) as acuprsnsntrls_nombre_completo	-- atributo homologado
	from prep_primas_arl_etp_4_dcs_1 parndss
), prep_primas_arl_etp_5_pre_1 as (
	
	-- Acá se debe tener en cuenta que lo que se debe hacer antes es llevar los cambios a la trazabilidad
	
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.acuprsnsjrdcs_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsjrdcs_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial				-- 										atributo insumo
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2			--										atributo validatorio
		, parndss.acuprsnsjrdcs_nombre_comercial_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsjrdcs_nombre_comercial_dec			--										atributo decision
		, parndss.acuprsnsjrdcs_razon_social					-- 										atributo insumo
		, parndss.acuprsnsjrdcs_razon_social_val_1				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_val_2				--										atributo validatorio
		, parndss.acuprsnsjrdcs_razon_social_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsjrdcs_razon_social_dec				--										atributo decision
		, parndss.acuprsnsntrls_cod_tipo_identificacion			--										atributo insumo
		, parndss.acuprsnsntrls_nid_numero_identificacion		--										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_primer_apellido_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_primer_apellido_dec				--										atributo decision
		, parndss.acuprsnsntrls_segundo_apellido				-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_apellido_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_1_rem_1	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_apellido_val_2_rem_2	--										atributo remediado
		, parndss.acuprsnsntrls_segundo_apellido_dec			--										atributo decision
		, parndss.acuprsnsntrls_primer_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_primer_nombre_val_1				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_val_2				--										atributo validatorio
		, parndss.acuprsnsntrls_primer_nombre_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_primer_nombre_dec				--										atributo decision
		, parndss.acuprsnsntrls_segundo_nombre					-- 										atributo insumo
		, parndss.acuprsnsntrls_segundo_nombre_val_1			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_1_rem_1		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_val_2			--										atributo validatorio
		, parndss.acuprsnsntrls_segundo_nombre_val_2_rem_2		--										atributo remediado
		, parndss.acuprsnsntrls_segundo_nombre_dec				--										atributo decision
		, parndss.acuprsnsntrls_nombre_completo					--										atributo homologado
		, (case
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is null and parndss.acuprsnsjrdcs_nid_numero_identificacion is null then parndss.acuprsnsntrls_cod_tipo_identificacion
				else parndss.acuprsnsjrdcs_cod_tipo_identificacion
			end) as cod_tipo_identificacion_tercero_p			-- 										atributo preparado
		, (case
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is null and parndss.acuprsnsjrdcs_nid_numero_identificacion is null then parndss.acuprsnsntrls_nid_numero_identificacion
				else parndss.acuprsnsjrdcs_nid_numero_identificacion
			end) as nid_numero_identificacion_tercero_p			-- 										atributo preparado
		, (case
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is not null and parndss.acuprsnsjrdcs_nid_numero_identificacion is not null and 	parndss.acuprsnsjrdcs_nombre_comercial is not null and (parndss.acuprsnsjrdcs_nombre_comercial = parndss.acuprsnsjrdcs_razon_social) then parndss.acuprsnsjrdcs_nombre_comercial
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is not null and parndss.acuprsnsjrdcs_nid_numero_identificacion is not null and 	parndss.acuprsnsjrdcs_nombre_comercial is null then parndss.acuprsnsjrdcs_razon_social            
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is not null and parndss.acuprsnsjrdcs_nid_numero_identificacion is not null and 	parndss.acuprsnsjrdcs_nombre_comercial is not null and parndss.acuprsnsjrdcs_nombre_comercial != parndss.acuprsnsjrdcs_razon_social then parndss.acuprsnsjrdcs_razon_social
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is not null and parndss.acuprsnsjrdcs_nid_numero_identificacion is not null then parndss.acuprsnsjrdcs_nombre_comercial
				else parndss.acuprsnsntrls_nombre_completo
			end) as nom_tercero									-- 										atributo preparado
		, (case
				when parndss.acuprsnsjrdcs_cod_tipo_identificacion is not null and parndss.acuprsnsjrdcs_nid_numero_identificacion is not null then 0
				when parndss.acuprsnsntrls_cod_tipo_identificacion is not null and parndss.acuprsnsntrls_nid_numero_identificacion is not null then 1				
				else -1
			end) as val_razon_natural							-- 										atributo preparado
	from prep_primas_arl_etp_4_dcs_2 parndss -- 1 si es persona juridica ; 2 si es persona natural ; -1 si no cumple ninguna de las dos condiciones

), prep_primas_arl_etp_5_pre_2 as (
	
	-- Acá se debe tener en cuenta que lo que se debe hacer antes es llevar los cambios a la trazabilidad
	
	select /*+ parallel(4) */
		  parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.cod_tipo_identificacion_tercero_p				-- 										atributo preparado
		, parndss.nid_numero_identificacion_tercero_p			-- 										atributo preparado
		, parndss.nom_tercero									-- 										atributo preparado
		, parndss.val_razon_natural								-- 										atributo preparado
	from prep_primas_arl_etp_5_pre_1 parndss
	group by parndss.parndss_nid_poliza							-- nid_poliza							atributo salida
		, parndss.parndss_nid_endoso							-- nid_endoso							atributo salida
		, parndss.parndss_vlr_prima								-- vlr_prima							atributo salida
		, parndss.parndss_fec_expedicion						-- fec_expedicion						atributo salida
		, parndss.parndss_periodo								-- per_expedicion						atributo salida
		, parndss.parndss_fec_proceso_point						-- fec_proceso_point					atributo salida
		, parndss.parndss_periodo_point							-- per_proceso_point					atributo salida
		, parndss.parndss_cod_tipo_endoso						-- cod_tipo_endoso						atributo salida
		, parndss.parndss_cod_tipo_endoso_arp					-- cod_tipo_endoso_arp					atributo salida
		, parndss.parndss_modulo								-- modulo								atributo salida
		, parndss.parndss_cod_sucursal_alfa						-- cod_sucursal_alfa					atributo salida
		, parndss.cgrscrslslf_nombre							-- nom_sucursal_alfa					atributo salida
		, parndss.parflcns_nid_afiliacion						-- nid_afiliacion						atributo salida
		, parndss.parflcns_cod_tipo_identificacion				-- cod_tipo_identificacion_tercero		atributo salida
		, parndss.parflcns_nid_numero_identificacion			-- nid_numero_identificacion_tercero	atributo salida
		, parndss.cod_tipo_identificacion_tercero_p				-- 										atributo preparado
		, parndss.nid_numero_identificacion_tercero_p			-- 										atributo preparado
		, parndss.nom_tercero									-- 										atributo preparado
		, parndss.val_razon_natural								-- 										atributo preparado

), prep_primas_arl_99 as (
	select /*+ parallel(4) */
		  parndss_nid_poliza									as nid_poliza							-- 	atributo salida
		, parndss_nid_endoso									as nid_endoso							-- 	atributo salida
		, parndss_vlr_prima										as vlr_prima							-- 	atributo salida
		, parndss_fec_expedicion								as fec_expedicion						-- 	atributo salida
		, parndss_periodo										as per_expedicion						-- 	atributo salida
		, parndss_fec_proceso_point								as fec_proceso_point					-- 	atributo salida
		, parndss_periodo_point									as per_proceso_point					-- 	atributo salida
		, parndss_cod_tipo_endoso								as cod_tipo_endoso						-- 	atributo salida
		, parndss_cod_tipo_endoso_arp							as cod_tipo_endoso_arp					-- 	atributo salida
		, parndss_modulo										as modulo								-- 	atributo salida
		, parndss_cod_sucursal_alfa								as cod_sucursal_alfa					-- 	atributo salida
		, cgrscrslslf_nombre									as nom_sucursal_alfa					-- 	atributo salida
		, parflcns_nid_afiliacion								as nid_afiliacion						-- 	atributo salida
		, cod_tipo_identificacion_tercero_p						as cod_tipo_identificacion_tercero		-- 	atributo preparado
		, nid_numero_identificacion_tercero_p					as nid_numero_identificacion_tercero	-- 	atributo preparado
		, nom_tercero											--											atributo preparado
		, val_razon_natural										--											atributo preparado
	from prep_primas_arl_etp_5_pre_2
)
select
	  *
from prep_primas_arl_99
order by per_proceso_point
	, nid_poliza
	, nid_endoso
;
/**
 * Engine-side registrations of workflow types: type, version, and the forward
 * activities that make up the projection layout.
 *
 * <p>Definitions live in {@code engine}, not {@code engine-api}. The version
 * admitted is copied onto {@code workflow_instance.definition_version} and sent
 * on every workflow task so the worker's decision code can reject a version it
 * does not know. Since Phase 14 a definition is not the workflow's logic: the
 * worker replays history and returns commands. Step order in the projection is
 * {@code position}, not name.
 */
package com.workflowengine.domain;

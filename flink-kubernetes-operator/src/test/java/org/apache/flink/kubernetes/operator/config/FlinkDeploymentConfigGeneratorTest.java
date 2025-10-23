/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.kubernetes.operator.config;

import org.apache.flink.client.deployment.ClusterSpecification;
import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.KubernetesJobManagerSpecification;
import org.apache.flink.kubernetes.kubeclient.decorators.FlinkConfMountDecorator;
import org.apache.flink.kubernetes.operator.api.FlinkDeployment;
import org.apache.flink.kubernetes.operator.kubeclient.factory.StandaloneKubernetesJobManagerFactory;
import org.apache.flink.kubernetes.operator.kubeclient.parameters.StandaloneKubernetesJobManagerParameters;
import org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.api.model.ConfigMap;
import org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.api.model.HasMetadata;
import org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.api.model.Pod;
import org.apache.flink.kubernetes.utils.Constants;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Test for generating config.yaml from FlinkDeployment YAML file. */
public class FlinkDeploymentConfigGeneratorTest {

    // Hard-coded path to the source YAML file
    private static final String SOURCE_YAML_PATH =
            "/Users/lozeryan/parallel/basic-linode/service/flink-work/bugs/entity-classifier.yaml";

    private static final String CLUSTER_ID = "test-cluster";

    private KubernetesJobManagerSpecification jmSpec;

    @BeforeEach
    public void setup() throws Exception {
        File yamlFile = new File(SOURCE_YAML_PATH);

        ObjectMapper objectMapper = new ObjectMapper(new YAMLFactory());
        FlinkDeployment deployment = objectMapper.readValue(yamlFile, FlinkDeployment.class);
        assertNotNull(deployment, "Failed to parse FlinkDeployment from YAML");

        // Build effective configuration using FlinkConfigBuilder
        Configuration flinkConfig =
                FlinkConfigBuilder.buildFrom(
                        deployment.getMetadata().getNamespace() != null
                                ? deployment.getMetadata().getNamespace()
                                : "default",
                        deployment.getMetadata().getName(),
                        deployment.getSpec(),
                        new Configuration());

        flinkConfig.set(BlobServerOptions.PORT, String.valueOf(Constants.BLOB_SERVER_PORT));

        // Create pod template from deployment
        FlinkPod podTemplate = createPodTemplateFromDeployment(deployment);

        // Create ClusterSpecification
        ClusterSpecification clusterSpecification =
                new ClusterSpecification.ClusterSpecificationBuilder()
                        .setMasterMemoryMB(1024)
                        .setTaskManagerMemoryMB(2048)
                        .setSlotsPerTaskManager(2)
                        .createClusterSpecification();

        // Create StandaloneKubernetesJobManagerParameters
        StandaloneKubernetesJobManagerParameters jmParameters =
                new StandaloneKubernetesJobManagerParameters(flinkConfig, clusterSpecification);

        // Build KubernetesJobManagerSpecification
        jmSpec =
                StandaloneKubernetesJobManagerFactory.buildKubernetesJobManagerSpecification(
                        podTemplate, jmParameters);
    }

    private FlinkPod createPodTemplateFromDeployment(FlinkDeployment deployment) {
        // Get pod template from deployment spec (non-shaded)
        PodTemplateSpec podTemplateSpec = deployment.getSpec().getJobManager().getPodTemplate();

        if (podTemplateSpec == null) {
            return new FlinkPod.Builder().build();
        }

        // Convert non-shaded PodTemplateSpec to shaded Pod using YAML serialization
        String yaml = io.fabric8.kubernetes.client.utils.Serialization.asYaml(podTemplateSpec);
        Pod shadedPod =
                org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.client.utils
                        .Serialization.unmarshal(yaml, Pod.class);

        // Extract main container if present
        org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.api.model.Container
                mainContainer = null;
        if (shadedPod.getSpec() != null
                && shadedPod.getSpec().getContainers() != null
                && !shadedPod.getSpec().getContainers().isEmpty()) {
            mainContainer = shadedPod.getSpec().getContainers().get(0);
        }

        return new FlinkPod.Builder()
                .withPod(shadedPod)
                .withMainContainer(
                        mainContainer != null
                                ? mainContainer
                                : new org.apache.flink.kubernetes.shaded.io.fabric8.kubernetes.api
                                        .model.ContainerBuilder()
                                        .build())
                .build();
    }

    @Test
    public void testFlinkConfConfigMap() throws IOException {
        // Extract ConfigMap from accompanying resources
        List<HasMetadata> accompanyingResources = jmSpec.getAccompanyingResources();
        
        String expectedConfigMapName = FlinkConfMountDecorator.getFlinkConfConfigMapName(CLUSTER_ID);
        
        List<ConfigMap> configMaps = accompanyingResources.stream()
                .filter(x -> x instanceof ConfigMap)
                .map(x -> (ConfigMap) x)
                //.filter(cm -> cm.getMetadata().getName().equals(expectedConfigMapName))
                .collect(Collectors.toList());
        
        assertNotNull(configMaps, "No ConfigMaps found");
        assertEquals(1, configMaps.size(), "Expected exactly one ConfigMap");
        
        ConfigMap resultConfigMap = configMaps.get(0);

        // Verify ConfigMap was created
        assertNotNull(resultConfigMap, "ConfigMap was not generated");

        // Verify ConfigMap has labels
        assertNotNull(resultConfigMap.getMetadata().getLabels(), "ConfigMap labels are missing");

        // Verify ConfigMap has data
        final Map<String, String> resultData = resultConfigMap.getData();
        assertNotNull(resultData, "ConfigMap data is missing");

        // Print ConfigMap details for debugging
        System.out.println("\n=== ConfigMap Details ===");
        System.out.println("Name: " + resultConfigMap.getMetadata().getName());
        System.out.println("Labels: " + resultConfigMap.getMetadata().getLabels());
        System.out.println("Data keys: " + resultData.keySet());
        System.out.println("=== End of ConfigMap Details ===\n");
    }
}

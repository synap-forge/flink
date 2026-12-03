/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.client.deployment;

import org.apache.flink.client.deployment.executors.RemoteExecutor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.util.TemporaryClassLoaderContext;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for the {@link DefaultClusterClientServiceLoader}. */
public class ClusterClientServiceLoaderTest {

    private static final String VALID_TARGET = "existing";
    private static final String AMBIGUOUS_TARGET = "duplicate";
    private static final String NON_EXISTING_TARGET = "non-existing";

    private static final int VALID_ID = 42;

    private ClusterClientServiceLoader serviceLoaderUnderTest;

    @TempDir private Path tmpDir;

    @Test
    void testDiscoveryWithoutOptionalDependencies() throws Exception {
        final String serviceName = "META-INF/services/" + ClusterClientFactory.class.getName();
        final Path serviceFile = tmpDir.resolve(serviceName);
        Files.createDirectories(serviceFile.getParent());
        Files.writeString(
                serviceFile,
                MissingDependencyClusterClientFactory.class.getName()
                        + "\n"
                        + StandaloneClientFactory.class.getName());
        try (URLClassLoader classLoader =
                        new URLClassLoader(
                                new URL[] {
                                    ClusterClientServiceLoaderTest.class
                                            .getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                },
                                getClass().getClassLoader()) {
                            @Override
                            protected Class<?> loadClass(String name, boolean resolve)
                                    throws ClassNotFoundException {
                                if (name.equals(OptionalDependency.class.getName())) {
                                    throw new ClassNotFoundException(name);
                                }
                                if (name.equals(
                                        MissingDependencyClusterClientFactory.class.getName())) {
                                    final Class<?> loaded = findLoadedClass(name);
                                    return loaded == null ? findClass(name) : loaded;
                                }
                                return super.loadClass(name, resolve);
                            }

                            @Override
                            public Enumeration<URL> getResources(String name) throws IOException {
                                if (name.equals(serviceName)) {
                                    return Collections.enumeration(
                                            Collections.singleton(serviceFile.toUri().toURL()));
                                }
                                return super.getResources(name);
                            }
                        };
                TemporaryClassLoaderContext ignored = TemporaryClassLoaderContext.of(classLoader)) {
            assertThat(serviceLoaderUnderTest.getApplicationModeTargetNames()).isEmpty();
            testStandaloneClusterClientFactoryDiscovery();
        }
    }

    /** Optional provider whose constructor signature requires an unavailable dependency. */
    public static class MissingDependencyClusterClientFactory extends StandaloneClientFactory {
        public MissingDependencyClusterClientFactory() {}

        public MissingDependencyClusterClientFactory(OptionalDependency dependency) {}
    }

    /** Dependency hidden from the provider's classloader. */
    public static class OptionalDependency {}

    @BeforeEach
    public void init() {
        serviceLoaderUnderTest = new DefaultClusterClientServiceLoader();
    }

    @Test
    public void testStandaloneClusterClientFactoryDiscovery() {
        final Configuration config = new Configuration();
        config.set(DeploymentOptions.TARGET, RemoteExecutor.NAME);

        ClusterClientFactory<StandaloneClusterId> factory =
                serviceLoaderUnderTest.getClusterClientFactory(config);
        assertThat(factory).isInstanceOf(StandaloneClientFactory.class);
    }

    @Test
    public void testFactoryDiscovery() {
        final Configuration config = new Configuration();
        config.set(DeploymentOptions.TARGET, VALID_TARGET);

        final ClusterClientFactory<Integer> factory =
                serviceLoaderUnderTest.getClusterClientFactory(config);
        assertThat(factory).isNotNull();

        final Integer id = factory.getClusterId(config);
        assertThat(id).isEqualTo(VALID_ID);
    }

    @Test
    public void testMoreThanOneCompatibleFactoriesException() {
        assertThatThrownBy(
                        () -> {
                            final Configuration config = new Configuration();
                            config.set(DeploymentOptions.TARGET, AMBIGUOUS_TARGET);

                            serviceLoaderUnderTest.getClusterClientFactory(config);
                        })
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testNoFactoriesFound() {
        assertThatThrownBy(
                        () -> {
                            final Configuration config = new Configuration();
                            config.set(DeploymentOptions.TARGET, NON_EXISTING_TARGET);

                            final ClusterClientFactory<Integer> factory =
                                    serviceLoaderUnderTest.getClusterClientFactory(config);
                        })
                .isInstanceOf(IllegalStateException.class);
    }

    /** Test {@link ClusterClientFactory} that is successfully discovered. */
    public static class ValidClusterClientFactory extends BaseTestingClusterClientFactory {

        public static final String ID = VALID_TARGET;

        @Override
        public boolean isCompatibleWith(Configuration configuration) {
            return configuration.get(DeploymentOptions.TARGET).equals(VALID_TARGET);
        }

        @Nullable
        @Override
        public Integer getClusterId(Configuration configuration) {
            return VALID_ID;
        }
    }

    /** Test {@link ClusterClientFactory} that has a duplicate. */
    public static class FirstCollidingClusterClientFactory extends BaseTestingClusterClientFactory {

        public static final String ID = AMBIGUOUS_TARGET;

        @Override
        public boolean isCompatibleWith(Configuration configuration) {
            return configuration.get(DeploymentOptions.TARGET).equals(AMBIGUOUS_TARGET);
        }
    }

    /** Test {@link ClusterClientFactory} that has a duplicate. */
    public static class SecondCollidingClusterClientFactory
            extends BaseTestingClusterClientFactory {

        public static final String ID = AMBIGUOUS_TARGET;

        @Override
        public boolean isCompatibleWith(Configuration configuration) {
            return configuration.get(DeploymentOptions.TARGET).equals(AMBIGUOUS_TARGET);
        }
    }

    /**
     * A base test {@link ClusterClientFactory} that supports no operation and is meant to be
     * extended.
     */
    public static class BaseTestingClusterClientFactory implements ClusterClientFactory<Integer> {

        @Override
        public boolean isCompatibleWith(Configuration configuration) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ClusterDescriptor<Integer> createClusterDescriptor(Configuration configuration) {
            throw new UnsupportedOperationException();
        }

        @Nullable
        @Override
        public Integer getClusterId(Configuration configuration) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ClusterSpecification getClusterSpecification(Configuration configuration) {
            throw new UnsupportedOperationException();
        }
    }
}

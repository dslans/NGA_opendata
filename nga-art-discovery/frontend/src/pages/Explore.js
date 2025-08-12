import React from 'react';
import styled from 'styled-components';

const Container = styled.div`
  max-width: 1200px;
  margin: 0 auto;
  padding: ${props => props.theme.spacing['2xl']} ${props => props.theme.spacing.md};
`;

const Title = styled.h1`
  font-size: 2rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const ComingSoonCard = styled.div`
  background: white;
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.lg};
  padding: ${props => props.theme.spacing['3xl']};
  text-align: center;
`;

const ComingSoonTitle = styled.h2`
  font-size: 1.5rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const ComingSoonDescription = styled.p`
  font-size: 1.1rem;
  line-height: 1.6;
  color: ${props => props.theme.colors.textLight};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const FeatureList = styled.ul`
  list-style: none;
  padding: 0;
  margin: ${props => props.theme.spacing.lg} 0;
  text-align: left;
  max-width: 600px;
  margin-left: auto;
  margin-right: auto;
`;

const FeatureItem = styled.li`
  padding: ${props => props.theme.spacing.md} 0;
  border-bottom: 1px solid ${props => props.theme.colors.gray200};
  color: ${props => props.theme.colors.textLight};
  
  &:before {
    content: "✨";
    margin-right: ${props => props.theme.spacing.md};
  }
`;

const Explore = () => {
  return (
    <Container>
      <Title>Explore the Collection</Title>
      
      <ComingSoonCard>
        <ComingSoonTitle>Coming Soon!</ComingSoonTitle>
        <ComingSoonDescription>
          We're building an amazing exploration experience that will let you dive deep 
          into the National Gallery of Art's collection.
        </ComingSoonDescription>
        
        <FeatureList>
          <FeatureItem>Browse artworks by artist, period, or style</FeatureItem>
          <FeatureItem>Advanced search and filtering options</FeatureItem>
          <FeatureItem>Detailed artwork information and history</FeatureItem>
          <FeatureItem>Create custom collections and favorites</FeatureItem>
          <FeatureItem>Interactive artwork comparisons</FeatureItem>
          <FeatureItem>Educational content and guided tours</FeatureItem>
        </FeatureList>
        
        <ComingSoonDescription>
          In the meantime, try our <a href="/quiz" style={{color: '#4a90e2'}}>personalized quiz</a> to 
          discover artworks that match your taste!
        </ComingSoonDescription>
      </ComingSoonCard>
    </Container>
  );
};

export default Explore;
